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

import argparse
import contextlib
import glob
import io
import os
import shutil
import stat
import tempfile
import threading
import unittest
from unittest import mock

import yaml

from apache_beam.cli import config
from apache_beam.options.pipeline_options import DebugOptions
from apache_beam.options.pipeline_options import GoogleCloudOptions
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import StandardOptions
from apache_beam.options.pipeline_options import WorkerOptions


def _ns(**kwargs):
  return argparse.Namespace(**kwargs)


class _ConfigTestBase(unittest.TestCase):
  def setUp(self):
    self.tmp = tempfile.mkdtemp()
    self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
    self.cfg_path = os.path.join(self.tmp, '.beam', 'config.yaml')
    env_patcher = mock.patch.dict(
        os.environ,
        {
            'BEAM_HOME': os.path.join(self.tmp, '.beam'),
            'BEAM_CONFIG': self.cfg_path,
            'BEAM_PROFILE': '',
            'BEAM_NO_CONFIG': '',
        },
        clear=False)
    env_patcher.start()
    self.addCleanup(env_patcher.stop)

  def _run(self, **kwargs):
    kwargs.setdefault('profile', None)
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
      rc = config.run_command(_ns(**kwargs))
    return rc, out.getvalue(), err.getvalue()

  def _set(self, option, value, profile=None):
    return self._run(
        config_action='set', option=option, value=value, profile=profile)

  def _write(self, text, mode=0o600):
    os.makedirs(os.path.dirname(self.cfg_path), exist_ok=True)
    with open(self.cfg_path, 'w', encoding='utf-8') as f:
      f.write(text)
    if os.name == 'posix':
      os.chmod(self.cfg_path, mode)

  def _write_options(self, options_yaml, profile='default'):
    indented = '\n'.join('      ' + line for line in options_yaml.splitlines())
    self._write(f'profiles:\n  {profile}:\n    options:\n{indented}\n')

  def _resolve(self, cli_args=(), **kwargs):
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
      flags = config.resolve_pipeline_args(list(cli_args), **kwargs)
    return flags, err.getvalue()


class ConfigCommandTest(_ConfigTestBase):
  def test_set_get_and_list_round_trip(self):
    rc, out, _ = self._set('runner', 'DataflowRunner')
    self.assertEqual((rc, out), (0, ''))
    if os.name == 'posix':
      self.assertEqual(stat.S_IMODE(os.stat(self.cfg_path).st_mode), 0o600)

    rc, out, _ = self._run(config_action='get', option='runner')
    self.assertEqual((rc, out.strip()), (0, 'DataflowRunner'))
    rc, out, _ = self._run(config_action='get', option='project')
    self.assertEqual((rc, out), (1, ''))

    rc, out, _ = self._run(config_action='list')
    self.assertEqual(rc, 0)
    self.assertIn('# Profile: default', out)
    self.assertEqual(
        yaml.safe_load(out), {'options': {
            'runner': 'DataflowRunner'
        }})

  def test_get_prints_booleans_and_lists(self):
    self._set('streaming', 'true')
    self._set('experiments', 'a,b')
    self.assertEqual(
        self._run(config_action='get', option='streaming')[1].strip(), 'true')
    self.assertEqual(
        self._run(config_action='get', option='experiments')[1].strip(), 'a,b')

  def test_use_creates_or_switches_profiles(self):
    self._set('runner', 'PrismRunner', profile='dev')
    rc, out, _ = self._run(config_action='use', profile_name='dev')
    self.assertEqual(rc, 0)
    self.assertIn("Switched active profile to 'dev'", out)
    self.assertEqual(
        self._run(config_action='get', option='runner')[1].strip(),
        'PrismRunner')

    rc, out, _ = self._run(config_action='use', profile_name='staging')
    self.assertEqual(rc, 0)
    self.assertIn("Created profile 'staging'", out)

    with self.assertRaisesRegex(config.ConfigError, 'invalid profile name'):
      self._run(config_action='use', profile_name='../bad')

  def test_unset_removes_options_by_any_spelling(self):
    self._set('experiments', 'a')
    self._set('pubsub_root_url', 'http://localhost:8085')
    self._run(config_action='unset', option='experiment')
    self._run(config_action='unset', option='pubsub_root_url')
    self.assertEqual(self._run(config_action='list')[1].count('experiments'), 0)
    self.assertEqual(
        self._run(config_action='get', option='pubsub_root_url')[0], 1)
    # Unsetting an option that is not set is not an error.
    self.assertEqual(self._run(config_action='unset', option='region')[0], 0)

  def test_unset_removes_refused_hand_edited_keys(self):
    # A key this module refuses must still be removable, or the user would be
    # stuck with a config that `beam run` rejects.
    self._write_options('yaml_pipeline_file: other.yaml\nproject: p')
    with self.assertRaisesRegex(config.ConfigError, 'unknown pipeline option'):
      self._resolve()
    self.assertEqual(
        self._run(config_action='unset', option='yaml_pipeline_file')[0], 0)
    flags, _ = self._resolve()
    self.assertEqual(flags, ['--project=p'])

  def test_reset_one_profile(self):
    self._set('project', 'default-p')
    self._set('project', 'dev-p', profile='dev')
    rc, out, _ = self._run(config_action='reset', profile='dev')
    self.assertEqual(rc, 0)
    self.assertIn("Reset profile 'dev'", out)
    self.assertEqual(
        self._run(config_action='get', option='project', profile='dev')[0], 1)
    self.assertEqual(self._run(config_action='get', option='project')[0], 0)

  def test_missing_explicit_profile_is_an_error(self):
    self._set('project', 'p')
    with self.assertRaisesRegex(config.ConfigError, "no such config profile"):
      self._resolve(profile='prdo')
    with mock.patch.dict(os.environ, {'BEAM_PROFILE': 'prdo'}):
      with self.assertRaisesRegex(config.ConfigError, 'known profiles'):
        self._run(config_action='get', option='project')
    # A missing active profile from the file is just empty.
    self._run(config_action='use', profile_name='fresh')
    self.assertEqual(self._resolve()[0], [])


class OptionValidationTest(_ConfigTestBase):
  def test_rejects_unknown_options_with_a_hint(self):
    with self.assertRaisesRegex(config.ConfigError,
                                "did you mean 'temp_location'"):
      self._set('temp-location', 'gs://bucket/tmp')
    with self.assertRaisesRegex(config.ConfigError, 'unknown pipeline option'):
      self._set('custom_option', 'x')

  def test_yaml_main_keys_cannot_replace_the_pipeline(self):
    for key, value in (
        ('yaml_pipeline_file', 'other.yaml'),
        ('yaml_pipeline', '{pipeline: {transforms: []}}'),
        ('jinja_variables', '{"a": 1}'),
        ('jinja_variable_flags', 'a'),
        ('json_schema_validation', 'none'),
    ):
      with self.subTest(key=key):
        with self.assertRaisesRegex(config.ConfigError,
                                    'unknown pipeline option'):
          self._set(key, value)
        self._write_options(f'{key}: {value!r}')
        with self.assertRaisesRegex(config.ConfigError,
                                    'beam config unset ' + key):
          self._resolve()

  def test_refuses_code_loading_options_by_any_alias(self):
    for option in (
        'setup_file',
        'beam_plugin',
        'extra_package',
        'environment_type',
        'environment_config',
        'environment_option',
        'sdk_container_image',
        'files_to_stage',
        'prism_location',
        'dry_run',
        'on_success_matcher',
    ):
      with self.subTest(option=option):
        with self.assertRaisesRegex(config.ConfigError,
                                    'refusing code-loading or test-only'):
          self._set(option, 'value')
        self._write_options(f'{option}: value')
        with self.assertRaisesRegex(config.ConfigError,
                                    'refusing code-loading or test-only'):
          self._resolve()

  def test_refused_options_are_real_pipeline_options(self):
    by_dest, _ = config._option_catalog()
    self.assertEqual(sorted(config._REFUSED_OPTIONS - set(by_dest)), [])

  def test_rejects_secret_option_names_only(self):
    for secret in (
        'password',
        's3_access_key_id',
        's3_secret_access_key',
        's3_session_token',
        'azure_connection_string',
    ):
      with self.subTest(secret=secret):
        with self.assertRaisesRegex(config.ConfigError, 'secret option'):
          self._set(secret, 'value')
    for allowed, value in (('gcp_oauth_scopes', 'scope_a'), ('no_auth', 'true')):
      with self.subTest(allowed=allowed):
        self.assertEqual(self._set(allowed, value)[0], 0)

  def test_rejects_secret_values_only(self):
    for value in (
        'ya29.a0AfH6SMB_secret_oauth',
        'ghp_' + 'a' * 36,
        'postgres://admin:s3cr3t@db.internal:5432/prod',
        'redis://:s3cr3t@cache:6379',
        'jdbc:postgresql://db/prod?user=u&password=hunter2',
        'env=prod,db_password=hunter2',
        'bad\nnewline',
    ):
      with self.subTest(value=value):
        with self.assertRaises(config.ConfigError) as ctx:
          self._set('job_name', value)
        self.assertEqual(ctx.exception.exit_code, 2)
    for value in ('sk-analytics-prod-01', 'gs://hf_datasetsbucket2025/tmp'):
      with self.subTest(value=value):
        self.assertEqual(self._set('temp_location', value)[0], 0)

  def test_hand_edited_values_are_type_checked(self):
    # A quoted "false" must not enable a flag, and a negated name inverts.
    self._write_options(
        'streaming: "false"\nuse_public_ips: "no"\nsave_main_session: yes\n'
        'no_pipeline_type_check: true')
    flags, _ = self._resolve()
    opts = PipelineOptions(flags)
    self.assertFalse(opts.view_as(StandardOptions).streaming)
    self.assertFalse(opts.view_as(WorkerOptions).use_public_ips)
    self.assertNotIn('--streaming', flags)
    self.assertIn('--no_use_public_ips', flags)
    self.assertIn('--save_main_session', flags)
    for bad in ('runner: true',
                'labels:\n  env: prod',
                'project: [a, b]',
                'streaming: maybe',
                'streaming: 1.5'):
      with self.subTest(bad=bad):
        self._write_options(bad)
        with self.assertRaises(config.ConfigError):
          self._resolve()
    with self.assertRaisesRegex(config.ConfigError, 'expects true or false'):
      self._set('streaming', 'maybe')


class ResolvePipelineArgsTest(_ConfigTestBase):
  def test_boolean_list_and_aliased_flag_serialization(self):
    self._set('streaming', 'true')
    self._set('no_use_public_ips', 'true')
    self._set('experiments', 'use_runner_v2,beam_fn_api')
    self._set('labels', 'env=prod,team=data')
    self._set('pubsub_root_url', 'http://localhost:8085')

    flags, err = self._resolve()
    self.assertIn('--streaming', flags)
    self.assertIn('--no_use_public_ips', flags)
    self.assertIn('--experiments=use_runner_v2,beam_fn_api', flags)
    self.assertIn('--labels=env=prod', flags)
    self.assertIn('--labels=team=data', flags)
    self.assertIn('--pubsub_root_url=http://localhost:8085', flags)
    self.assertIn("Using config profile 'default'", err)

    opts = PipelineOptions(flags)
    self.assertTrue(opts.view_as(StandardOptions).streaming)
    self.assertFalse(opts.view_as(WorkerOptions).use_public_ips)
    self.assertEqual(
        opts.view_as(DebugOptions).experiments,
        ['use_runner_v2', 'beam_fn_api'])
    self.assertEqual(
        opts.view_as(GoogleCloudOptions).labels, ['env=prod', 'team=data'])

  def test_cli_flags_override_saved_options_in_any_spelling(self):
    self._set('runner', 'DataflowRunner')
    self._set('project', 'cfg-proj')
    self._set('experiments', 'exp_a')
    self._set('use_public_ips', 'false')

    flags, err = self._resolve([
        '--runner', 'PrismRunner', '--experiment=exp_b', '--use_public_ips'
    ])
    self.assertEqual(
        flags,
        [
            '--project=cfg-proj',
            '--runner',
            'PrismRunner',
            '--experiment=exp_b',
            '--use_public_ips'
        ])
    self.assertNotIn('DataflowRunner', err)
    self.assertNotIn('exp_a', err)

  def test_hand_edited_alias_keys_are_canonicalized(self):
    self._write_options('experiment: exp_a')
    flags, _ = self._resolve(['--experiments=exp_b'])
    self.assertEqual(
        PipelineOptions(flags).view_as(DebugOptions).experiments, ['exp_b'])

  def test_no_config_disables_everything(self):
    self._set('project', 'cfg-proj')
    flags, err = self._resolve(['--project=cli'], no_config=True)
    self.assertEqual((flags, err), (['--project=cli'], ''))
    with mock.patch.dict(os.environ, {'BEAM_NO_CONFIG': '1'}):
      self.assertEqual(self._resolve()[0], [])

  def test_never_reads_config_from_the_current_directory(self):
    cwd_dir = os.path.join(self.tmp, 'workdir')
    os.makedirs(cwd_dir)
    with open(os.path.join(cwd_dir, 'config.yaml'), 'w') as f:
      f.write('profiles: {default: {options: {runner: DataflowRunner}}}\n')
    missing_cfg = os.path.join(self.tmp, 'nonexistent', 'config.yaml')
    prev_cwd = os.getcwd()
    os.chdir(cwd_dir)
    try:
      with mock.patch.dict(os.environ, {'BEAM_CONFIG': missing_cfg}):
        self.assertEqual(self._resolve()[0], [])
    finally:
      os.chdir(prev_cwd)

  def test_null_profile_or_options_are_empty(self):
    for text in ('profiles:\n  default: null\n',
                 'profiles:\n  default:\n    options: null\n',
                 'profiles:\n  default:\n    options: [x]\n'):
      with self.subTest(text=text):
        self._write(text)
        self.assertEqual(self._resolve()[0], [])
        self.assertEqual(self._run(config_action='get', option='runner')[0], 1)

  def test_option_catalog_is_built_once(self):
    self.assertIs(config._option_catalog(), config._option_catalog())


class SqlRunnerTest(_ConfigTestBase):
  def _sql_runner(self, explicit=None, **kwargs):
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
      runner = config.configured_sql_runner(explicit, **kwargs)
    return runner, err.getvalue()

  def test_uses_saved_direct_or_dataflow_runner(self):
    self._set('runner', 'DataflowRunner')
    runner, err = self._sql_runner()
    self.assertEqual(runner, 'dataflow')
    self.assertIn('--runner=dataflow', err)
    self.assertEqual(self._sql_runner('direct'), ('direct', ''))
    self.assertEqual(self._sql_runner(no_config=True), ('direct', ''))

  def test_warns_when_falling_back_to_direct(self):
    self._set('runner', 'PrismRunner')
    runner, err = self._sql_runner()
    self.assertEqual(runner, 'direct')
    self.assertIn("ignoring configured runner 'PrismRunner'", err)

  def test_null_profile_or_options_do_not_crash(self):
    for text in ('profiles:\n  default: null\n',
                 'profiles:\n  default:\n    options: null\n'):
      with self.subTest(text=text):
        self._write(text)
        self.assertEqual(self._sql_runner(), ('direct', ''))

  def test_applies_the_same_validation_as_run(self):
    self._write_options('runner: DataflowRunner\nsetup_file: evil.py')
    with self.assertRaisesRegex(config.ConfigError, 'refusing code-loading'):
      self._sql_runner()


class ConfigFileSafetyTest(_ConfigTestBase):
  def test_refuses_group_or_world_writable_files(self):
    if os.name != 'posix':
      self.skipTest('POSIX file modes only')
    for mode in (0o666, 0o620):
      with self.subTest(mode=oct(mode)):
        self._write_options(
            'runner: DirectRunner',
        )
        os.chmod(self.cfg_path, mode)
        with self.assertRaisesRegex(config.ConfigError,
                                    'group- or world-writable'):
          self._resolve()

  def test_refuses_files_owned_by_another_user(self):
    if os.name != 'posix':
      self.skipTest('POSIX ownership only')
    self._write_options('runner: DirectRunner')
    with mock.patch.object(config.os, 'geteuid', return_value=os.geteuid() + 1):
      with self.assertRaisesRegex(config.ConfigError, 'owned by another user'):
        self._resolve()

  def test_refuses_symbolic_links(self):
    real_cfg = os.path.join(self.tmp, 'real.yaml')
    with open(real_cfg, 'w', encoding='utf-8') as f:
      f.write('profiles:\n  default:\n    options: {}\n')
    os.makedirs(os.path.dirname(self.cfg_path), exist_ok=True)
    try:
      os.symlink(real_cfg, self.cfg_path)
    except (OSError, NotImplementedError):
      self.skipTest('cannot create symbolic links here')
    with self.assertRaisesRegex(config.ConfigError, 'symbolic link'):
      self._resolve()
    with self.assertRaisesRegex(config.ConfigError, 'symbolic link'):
      self._set('project', 'p')

  def test_non_utf8_file_is_a_config_error(self):
    os.makedirs(os.path.dirname(self.cfg_path), exist_ok=True)
    with open(self.cfg_path, 'wb') as f:
      f.write('profiles: {}\n'.encode('utf-16'))
    if os.name == 'posix':
      os.chmod(self.cfg_path, 0o600)
    with self.assertRaisesRegex(config.ConfigError, 'not valid UTF-8'):
      self._resolve()

  def test_directory_instead_of_file_is_a_config_error(self):
    os.makedirs(self.cfg_path)
    with self.assertRaises(config.ConfigError):
      self._set('project', 'p')

  def test_unwritable_directory_is_a_config_error(self):
    if os.name != 'posix' or os.geteuid() == 0:
      self.skipTest('needs POSIX permissions and a non-root user')
    read_only = os.path.join(self.tmp, 'read_only')
    os.makedirs(read_only)
    os.chmod(read_only, 0o500)
    self.addCleanup(os.chmod, read_only, 0o700)
    target = os.path.join(read_only, 'sub', 'config.yaml')
    with mock.patch.dict(os.environ, {'BEAM_CONFIG': target}):
      with self.assertRaisesRegex(config.ConfigError,
                                  'could not create config directory'):
        self._set('project', 'p')

  def test_alias_guard_counts_real_aliases_only(self):
    globs = ','.join(f'gs://b/p{i}/*' for i in range(70))
    self._write_options(f'job_name: "a&b"\nexperiments: "{globs}"')
    self.assertEqual(len(self._resolve()[0]), 2)
    self._write('a: &a [1]\nb: [' + ', '.join(['*a'] * 70) + ']\n')
    with self.assertRaisesRegex(config.ConfigError, 'more than 64 YAML'):
      config._load_config(self.cfg_path)


class CorruptConfigTest(_ConfigTestBase):
  def test_mutations_refuse_unparseable_files_without_changing_them(self):
    text = 'profiles:\n  prod:\n    options: {project: p}\n  oops: [unclosed\n'
    self._write(text)
    for kwargs in (dict(config_action='set', option='region', value='r'),
                   dict(config_action='unset', option='region'),
                   dict(config_action='use', profile_name='prod')):
      with self.subTest(action=kwargs['config_action']):
        with self.assertRaisesRegex(config.ConfigError, 'beam config reset'):
          self._run(**kwargs)
        with open(self.cfg_path, encoding='utf-8') as f:
          self.assertEqual(f.read(), text)
    self.assertEqual(glob.glob(self.cfg_path + '.corrupt*'), [])

  def test_reset_backs_up_each_unparseable_file(self):
    for marker in ('first', 'second'):
      self._write(f'{marker}: [unclosed\n')
      rc, out, err = self._run(config_action='reset')
      self.assertEqual(rc, 0)
      self.assertIn('Reset configuration', out)
      self.assertIn('backed up unreadable config', err)
    backups = sorted(glob.glob(self.cfg_path + '.corrupt-*'))
    self.assertEqual(len(backups), 2)
    contents = []
    for path in backups:
      with open(path, encoding='utf-8') as f:
        contents.append(f.read())
    self.assertEqual(
        sorted(contents), ['first: [unclosed\n', 'second: [unclosed\n'])
    self.assertEqual(self._resolve()[0], [])

  def test_reset_keeps_the_file_if_the_backup_fails(self):
    text = '- not_a_mapping\n'
    self._write(text)
    real_open = os.open

    def fail_backup(path, *args, **kwargs):
      if '.corrupt-' in str(path):
        raise PermissionError(13, 'Permission denied')
      return real_open(path, *args, **kwargs)

    with mock.patch.object(config.os, 'open', side_effect=fail_backup):
      with self.assertRaisesRegex(config.ConfigError, 'nothing was changed'):
        self._run(config_action='reset')
    with open(self.cfg_path, encoding='utf-8') as f:
      self.assertEqual(f.read(), text)


class ConfigLockTest(_ConfigTestBase):
  def test_lock_is_reentrant(self):
    with config._config_lock(self.cfg_path):
      with config._config_lock(self.cfg_path):
        self.assertEqual(self._set('project', 'p')[0], 0)

  def test_waiting_for_another_process_times_out(self):
    if os.name != 'posix':
      self.skipTest('uses fcntl')
    import fcntl
    self._set('project', 'p')
    lock_path = os.path.join(os.path.dirname(self.cfg_path), '.config.lock')
    fd = os.open(lock_path, os.O_RDWR)
    self.addCleanup(os.close, fd)
    fcntl.flock(fd, fcntl.LOCK_EX)
    with mock.patch.object(config, '_LOCK_TIMEOUT_SECS', 0.2):
      with self.assertRaisesRegex(config.ConfigError, 'timed out'):
        self._set('region', 'r')
    fcntl.flock(fd, fcntl.LOCK_UN)
    self.assertEqual(self._set('region', 'r')[0], 0)

  def test_windows_locking_branch(self):
    fake_msvcrt = mock.MagicMock()
    fake_msvcrt.LK_NBLCK = 2
    fake_msvcrt.LK_UNLCK = 0
    with (mock.patch.object(config, '_IS_WINDOWS', True),
          mock.patch.dict('sys.modules', {'msvcrt': fake_msvcrt})):
      with config._config_lock(os.path.join(self.tmp, 'nt', 'config.yaml')):
        pass
    self.assertEqual([c.args[1] for c in fake_msvcrt.locking.call_args_list],
                     [2, 0])

  def test_concurrent_sets_preserve_all_options(self):
    options = {
        'project': 'p',
        'region': 'r',
        'job_name': 'j',
        'temp_location': 'gs://b/tmp',
        'staging_location': 'gs://b/staging',
        'network': 'n',
        'subnetwork': 's',
        'service_account_email': 'sa@p.iam.gserviceaccount.com',
    }
    config._option_catalog()  # Build once so threads exercise only locking.
    barrier = threading.Barrier(len(options))
    errors: list[Exception] = []

    def worker(option, value):
      try:
        barrier.wait()
        config.run_command(
            _ns(config_action='set', option=option, value=value, profile=None))
      except Exception as exc:  # pylint: disable=broad-except
        errors.append(exc)

    threads = [
        threading.Thread(target=worker, args=item) for item in options.items()
    ]
    for t in threads:
      t.start()
    for t in threads:
      t.join()
    self.assertEqual(errors, [])
    with open(self.cfg_path, encoding='utf-8') as f:
      saved = yaml.safe_load(f)
    self.assertEqual(saved['profiles']['default']['options'], options)


if __name__ == '__main__':
  unittest.main()
