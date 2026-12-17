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

"""User-level default `PipelineOptions` for the experimental `beam` command.

`beam config` stores named profiles in `~/.beam/config.yaml` using the same
`options:` YAML mapping that Beam YAML pipeline files use. `beam run`,
`beam pipe` and `beam sql` prepend the selected profile's options to their own
command line, so explicit flags and a pipeline file's `options:` block always
win.

The file is treated like `~/.bashrc`: it belongs to the user, and this module
does not try to protect users from options they deliberately save. What it
does guard against:

- Picking up configuration the user did not write. The file is read only from
  `~/.beam/config.yaml` (or `BEAM_CONFIG`), never from the current directory,
  and it is refused if it is a symbolic link, owned by another user, or
  writable by group or others.
- Configuration that changes what runs rather than how it runs. Only built-in
  Beam `PipelineOptions` are accepted, so keys read by `apache_beam.yaml.main`
  (such as `yaml_pipeline_file` or `jinja_variables`) can never replace the
  pipeline a command was asked to run. Options that make the submitting
  machine or the workers load code from a path, package, image or process
  (`_REFUSED_OPTIONS`) must be passed explicitly on the command line.
- Silent surprises. Values are type-checked against each option's definition
  (a quoted "false" never enables a flag), secrets are refused, the applied
  defaults are announced in one line on stderr, and a file that cannot be
  parsed is reported instead of being overwritten.

`--no-config` (or `BEAM_NO_CONFIG=1`) disables configuration completely for
scripts and CI.
"""

import argparse
import contextlib
import difflib
import errno
import functools
import os
import re
import stat
import sys
import tempfile
import threading
import time
from typing import Any
from typing import NamedTuple

_EXIT_NOT_FOUND = 1
_EXIT_USAGE = 2

# Upper bound for `~/.beam/config.yaml`; real files are a few hundred bytes.
_MAX_CONFIG_BYTES = 1024 * 1024

# How long a command waits for another `beam config` command to finish.
_LOCK_TIMEOUT_SECS = 10.0

_IS_WINDOWS = os.name == 'nt'


class ConfigError(Exception):
  """An error in `beam config`, reported to the user with `exit_code`.

  `is_corrupt` marks files that exist but cannot be parsed; `beam config reset`
  backs those up before starting over, and every other command refuses them.
  """
  def __init__(self, message, exit_code, *, is_corrupt: bool = False):
    super().__init__(message)
    self.exit_code = exit_code
    self.is_corrupt = is_corrupt


# Options that make the submitting machine or the workers load or execute code
# from a path, package, container image or process, plus test-only options.
# Saved defaults must never do that silently, so these must be passed on the
# command line. Entries are `PipelineOptions` dests (aliases such as
# `--beam_plugin` resolve to their dest before this check), and
# `config_test.py` checks that each entry is a real option.
_REFUSED_OPTIONS = frozenset([
    'beam_plugins',
    'beam_services',
    'docker_registry_push_url',
    'dry_run',
    'environment_config',
    'environment_options',
    'environment_type',
    'extra_packages',
    'files_to_stage',
    'flink_job_server_jar',
    'jar_cache_dir',
    'job_server_java_launcher',
    'maven_repository_url',
    'on_success_matcher',
    'pickle_library',
    'prebuild_sdk_container_base_image',
    'prebuild_sdk_container_engine',
    'prism_beam_version_override',
    'prism_location',
    'requirements_cache',
    'requirements_file',
    'sdk_container_image',
    'sdk_harness_container_image_overrides',
    'sdk_location',
    'setup_file',
    'spark_job_server_jar',
    'worker_harness_container_image',
])

_VALID_KEY_RE = re.compile(r'^[a-zA-Z][a-zA-Z0-9_-]*$')
_VALID_PROFILE_RE = re.compile(r'^[a-zA-Z0-9][a-zA-Z0-9._-]*$')

# Option names that hold credentials. Credentials belong in Application Default
# Credentials or environment variables, never in a plain-text defaults file.
# Matches the S3 and Azure credential options, but not `gcp_oauth_scopes` or
# `no_auth`.
_SECRET_KEY_RE = re.compile(
    r'(password|passwd|passphrase|secret|token|private[-_]?key|'
    r'signing[-_]?key|encryption[-_]?key|access[-_]?key|api[-_]?key|'
    r'bearer|authorization|jaas|credential|connection[-_]?string|'
    r'(?:^|[_.-])(?:pwd|cookie)(?:$|[_.-]))',
    re.IGNORECASE)

# Well-known credential token shapes. Lengths are set so that ordinary names
# (GCP project ids are at most 30 characters) do not match.
_SECRET_VALUE_TOKEN_RE = re.compile(
    r'(?:'
    r'\bya29\.[A-Za-z0-9._-]{8,}|'
    r'\bsk-[A-Za-z0-9_-]{32,}|'
    r'\bAIza[0-9A-Za-z_-]{30,}|'
    r'\bgh[pousr]_[A-Za-z0-9_]{30,}|'
    r'\bgithub_pat_[A-Za-z0-9_]{30,}|'
    r'\bhf_[A-Za-z0-9]{30,}|'
    r'\bAKIA[0-9A-Z]{16}\b|'
    r'\bxox[baprs]-[A-Za-z0-9-]{10,}|'
    r'\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}'
    r')')

# `scheme://user:password@host`, including an empty user
# (`redis://:password@host`) and JDBC-style `jdbc:postgresql://...`.
_INLINE_URI_CREDENTIALS_RE = re.compile(
    r'[a-zA-Z][a-zA-Z0-9+.-]*://[^/\s:@]*:[^/\s@]+@')

# `key=value` pairs separated by commas or query-string delimiters.
_KEY_VALUE_SPLIT_RE = re.compile(r'[,&?;]')

_UNSAFE_STDERR_TEXT_RE = re.compile(
    r'\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|'
    r'\x1b\[[0-9;?]*[ -/]*[@-~]|'
    r'\x1b[@-_]|\x1b|'
    r'[\x00-\x08\x0b-\x1f\x7f-\x9f'
    r'\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]')


class _OptionMeta(NamedTuple):
  """How one `PipelineOptions` dest is written on the command line."""
  dest: str
  primary_flag: str | None = None
  is_bool: bool = False
  true_flag: str | None = None
  false_flag: str | None = None
  is_comma_list: bool = False
  is_append_list: bool = False


def _sanitize_stderr_text(text: str) -> str:
  """Strips terminal escapes and bidi controls from user-controlled text."""
  return _UNSAFE_STDERR_TEXT_RE.sub('', str(text))


def _all_subclasses(cls):
  result = []
  for sub in cls.__subclasses__():
    result.append(sub)
    result.extend(_all_subclasses(sub))
  return result


@functools.lru_cache(maxsize=1)
def _option_catalog(
) -> tuple[dict[str, _OptionMeta], dict[str, tuple[str, bool | None]]]:
  """Returns `(by_dest, by_flag)` for every registered `PipelineOptions`.

  `by_flag` maps each flag name (without dashes) and each dest to
  `(dest, polarity)`, where polarity is True/False for `store_true` /
  `store_false` flags and None otherwise. Built from the options' own argparse
  definitions so that flags whose dest differs from their name
  (`--pubsub_root_url` -> `pubsubRootUrl`) and negated booleans
  (`--no_use_public_ips`) serialize exactly as `PipelineOptions` expects.
  """
  from apache_beam.options.pipeline_options import PipelineOptions

  parser = argparse.ArgumentParser(add_help=False, conflict_handler='resolve')
  for sub in _all_subclasses(PipelineOptions):
    sub._add_argparse_args(parser)

  by_dest: dict[str, _OptionMeta] = {}
  by_flag: dict[str, tuple[str, bool | None]] = {}
  for action in parser._actions:
    if not action.option_strings:
      continue
    dest = action.dest
    prev = by_dest.get(dest, _OptionMeta(dest=dest))
    cls_name = type(action).__name__
    long_flags = [s for s in action.option_strings if s.startswith('--')]
    dest_flag = f'--{dest}'
    primary = (
        dest_flag if dest_flag in action.option_strings else
        (long_flags[0] if long_flags else action.option_strings[0]))

    if cls_name in ('_StoreTrueAction', '_StoreFalseAction'):
      const_val = bool(getattr(action, 'const', cls_name == '_StoreTrueAction'))
      meta = prev._replace(
          is_bool=True,
          true_flag=primary if const_val else prev.true_flag,
          false_flag=primary if not const_val else prev.false_flag)
      for opt in action.option_strings:
        by_flag[opt.lstrip('-')] = (dest, const_val)
    else:
      meta = prev._replace(
          primary_flag=primary,
          is_comma_list=(cls_name == '_CommaSeparatedListAction'),
          is_append_list=(cls_name == '_AppendAction'))
      for opt in action.option_strings:
        by_flag[opt.lstrip('-')] = (dest, None)
    by_dest[dest] = meta
    by_flag.setdefault(dest, (dest, None))
  return by_dest, by_flag


def _fresh_config() -> dict[str, Any]:
  return {'active_profile': 'default', 'profiles': {'default': {'options': {}}}}


# --- Locking -----------------------------------------------------------------
#
# `beam config set/unset/use/reset` read, modify and rewrite the whole file, so
# two concurrent commands (for example two terminals, or a script setting
# several options in parallel) must not lose each other's writes. A per-path
# in-process RLock serializes threads, and an OS file lock on a sibling
# `.config.lock` file serializes processes. Both waits are bounded.

_CONFIG_LOCKS_GUARD = threading.Lock()
_CONFIG_INPROC_LOCKS: dict[str, threading.RLock] = {}
# Re-entrancy depth per (lock path, thread). Only read or written while the
# matching RLock is held, so it needs no further locking.
_CONFIG_LOCK_DEPTH: dict[tuple[str, int], int] = {}


def _get_inproc_lock(abs_key: str) -> threading.RLock:
  with _CONFIG_LOCKS_GUARD:
    lk = _CONFIG_INPROC_LOCKS.get(abs_key)
    if lk is None:
      lk = threading.RLock()
      _CONFIG_INPROC_LOCKS[abs_key] = lk
    return lk


def _lock_timeout_error(lock_path):
  return ConfigError(
      f'timed out after {_LOCK_TIMEOUT_SECS:g}s waiting for {lock_path}; '
      'another `beam config` command may still be running',
      _EXIT_USAGE)


def _acquire_os_lock(fd: int, lock_path: str) -> None:
  deadline = time.monotonic() + _LOCK_TIMEOUT_SECS
  while True:
    try:
      if _IS_WINDOWS:
        import msvcrt
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
      else:
        import fcntl
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
      return
    except OSError:
      if time.monotonic() >= deadline:
        raise _lock_timeout_error(lock_path) from None
      time.sleep(0.05)


def _release_os_lock(fd: int) -> None:
  try:
    if _IS_WINDOWS:
      import msvcrt
      os.lseek(fd, 0, os.SEEK_SET)
      msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    else:
      import fcntl
      fcntl.flock(fd, fcntl.LOCK_UN)
  except OSError:
    pass


def _open_lock_file(lock_path: str) -> int:
  if os.path.islink(lock_path):
    raise ConfigError(
        f'refusing symbolic link config lock file {lock_path}', _EXIT_USAGE)
  flags = os.O_CREAT | os.O_RDWR | getattr(os, 'O_NOFOLLOW', 0)
  try:
    fd = os.open(lock_path, flags, 0o600)
  except OSError as e:
    if e.errno == getattr(errno, 'ELOOP', None):
      raise ConfigError(
          f'refusing symbolic link config lock file {lock_path}',
          _EXIT_USAGE) from None
    raise ConfigError(
        f'could not open config lock file {lock_path}: {e.strerror or e}',
        _EXIT_USAGE) from None
  try:
    if not stat.S_ISREG(os.fstat(fd).st_mode):
      raise ConfigError(
          f'config lock file {lock_path} must be a regular file', _EXIT_USAGE)
    # msvcrt.locking locks a byte range, so make sure there is a byte to lock.
    if _IS_WINDOWS and os.fstat(fd).st_size == 0:
      os.write(fd, b'\0')
  except BaseException:
    os.close(fd)
    raise
  return fd


def _make_config_dir(parent: str) -> None:
  if os.path.islink(parent):
    raise ConfigError(
        f'refusing symbolic link config directory {parent}', _EXIT_USAGE)
  try:
    os.makedirs(parent, mode=0o700, exist_ok=True)
  except OSError as e:
    raise ConfigError(
        f'could not create config directory {parent}: {e.strerror or e}',
        _EXIT_USAGE) from None


@contextlib.contextmanager
def _config_lock(config_path: str):
  """Holds the lock for `config_path` across a read-modify-write."""
  parent = os.path.dirname(os.path.abspath(config_path)) or '.'
  _make_config_dir(parent)
  lock_path = os.path.join(parent, '.config.lock')
  inproc_lk = _get_inproc_lock(lock_path)
  if not inproc_lk.acquire(timeout=_LOCK_TIMEOUT_SECS):
    raise _lock_timeout_error(lock_path)
  try:
    depth_key = (lock_path, threading.get_ident())
    depth = _CONFIG_LOCK_DEPTH.get(depth_key, 0)
    if depth > 0:
      _CONFIG_LOCK_DEPTH[depth_key] = depth + 1
      try:
        yield
      finally:
        _CONFIG_LOCK_DEPTH[depth_key] = depth
      return

    fd = _open_lock_file(lock_path)
    try:
      _acquire_os_lock(fd, lock_path)
      _CONFIG_LOCK_DEPTH[depth_key] = 1
      try:
        yield
      finally:
        _CONFIG_LOCK_DEPTH.pop(depth_key, None)
        _release_os_lock(fd)
    finally:
      os.close(fd)
  finally:
    inproc_lk.release()


# --- Commands ----------------------------------------------------------------


def run_command(args, config_path=None):
  """Executes `beam config <action>` and returns an exit code."""
  path = _default_config_path(config_path)
  action = args.config_action

  if action == 'use':
    profile = _validate_profile_name(args.profile_name)
    with _config_lock(path):
      data = _load_for_mutation(path)
      created = profile not in data['profiles']
      data['active_profile'] = profile
      _ensure_profile_options(data, profile)
      _save_config(path, data)
    if created:
      print(f'Created profile {profile!r} and made it active ({path}).')
    else:
      print(f'Switched active profile to {profile!r} ({path}).')
    return 0

  if action == 'reset':
    return _reset(path, getattr(args, 'profile', None))

  if action == 'set':
    dest, value = _parse_key_value(args.option, args.value)
    with _config_lock(path):
      data = _load_for_mutation(path)
      profile = _select_profile(data, getattr(args, 'profile', None))
      _ensure_profile_options(data, profile)[dest] = value
      _save_config(path, data)
    return 0

  if action == 'unset':
    key = _validate_key_syntax(args.option)
    with _config_lock(path):
      data = _load_for_mutation(path)
      profile = _select_profile(
          data, getattr(args, 'profile', None), must_exist=True)
      options = _ensure_profile_options(data, profile)
      # Remove the key exactly as written first, so that options this module
      # now refuses (for example a hand-edited `yaml_pipeline_file`) can still
      # be removed; then try the option's canonical dest.
      if options.pop(key, None) is None:
        entry = _option_catalog()[1].get(key)
        if entry is not None:
          options.pop(entry[0], None)
      _save_config(path, data)
    return 0

  data = _load_config(path) or _fresh_config()
  profile = _select_profile(
      data, getattr(args, 'profile', None), must_exist=True)
  options = _profile_options(data, profile)

  if action == 'get':
    key = _validate_key_syntax(args.option)
    entry = _option_catalog()[1].get(key)
    dest = key if key in options or entry is None else entry[0]
    if dest not in options:
      return _EXIT_NOT_FOUND
    val = options[dest]
    if isinstance(val, bool):
      print('true' if val else 'false')
    elif isinstance(val, list):
      print(','.join(str(x) for x in val))
    else:
      print(val)
    return 0

  # action == 'list'
  import yaml
  dumper = getattr(yaml, 'CSafeDumper', yaml.SafeDumper)
  print(f'# Profile: {profile} ({path})')
  print(yaml.dump({'options': options}, Dumper=dumper, sort_keys=False), end='')
  return 0


def _reset(path, explicit_profile):
  """Empties one profile, or replaces the whole file with a fresh config.

  This is the one command that accepts a file that cannot be parsed: it is
  copied to a new timestamped `.corrupt-*` backup first, and nothing is
  overwritten if the backup fails.
  """
  clean_prof = (
      _validate_profile_name(explicit_profile) if explicit_profile else None)
  with _config_lock(path):
    if clean_prof:
      data = _load_for_mutation(path)
      data['profiles'][clean_prof] = {'options': {}}
      _save_config(path, data)
      print(f'Reset profile {clean_prof!r} ({path}).')
      return 0
    try:
      _load_config(path)
    except ConfigError as err:
      if not err.is_corrupt:
        raise
      backup_path = _backup_corrupt_config(path)
      print(
          _sanitize_stderr_text(
              f'warning: backed up unreadable config {path} to {backup_path}'),
          file=sys.stderr)
    _save_config(path, _fresh_config())
  print(f'Reset configuration ({path}).')
  return 0


def _backup_corrupt_config(path: str) -> str:
  """Copies `path` to a new `path.corrupt-<timestamp>[-N]` file (0600)."""
  stamp = time.strftime('%Y%m%dT%H%M%S')
  try:
    with open(path, 'rb') as src:
      payload = src.read(_MAX_CONFIG_BYTES + 1)
    for attempt in range(100):
      suffix = f'-{attempt}' if attempt else ''
      backup_path = f'{path}.corrupt-{stamp}{suffix}'
      flags = (
          os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0)
          | getattr(os, 'O_BINARY', 0))
      try:
        fd = os.open(backup_path, flags, 0o600)
      except FileExistsError:
        continue
      with os.fdopen(fd, 'wb') as dst:
        dst.write(payload)
      return backup_path
  except OSError as e:
    raise ConfigError(
        f'could not back up unreadable config {path}: {e.strerror or e}; '
        'nothing was changed',
        _EXIT_USAGE) from None
  raise ConfigError(
      f'could not choose a backup name for {path}; nothing was changed',
      _EXIT_USAGE)


def resolve_pipeline_args(
    cli_args, profile=None, no_config=False, config_path=None) -> list[str]:
  """Prepends the profile's non-overridden options to `cli_args`.

  Announces the applied flags in one line on stderr. Raises ConfigError if the
  profile holds an option that is not a built-in `PipelineOptions`, is refused,
  or has a value of the wrong type.
  """
  if _is_disabled(no_config):
    return list(cli_args)
  path = _default_config_path(config_path)
  data = _load_config(path)
  if data is None:
    return list(cli_args)
  active = _select_profile(data, profile, must_exist=True)
  entries = _validated_profile(data, active, path)
  if not entries:
    return list(cli_args)

  overridden = _overridden_dests(cli_args)
  injected: list[str] = []
  for dest, flags in entries:
    if dest not in overridden:
      injected.extend(flags)

  if injected:
    print(
        _sanitize_stderr_text(
            f'Using config profile {active!r} ({path}): {" ".join(injected)}'),
        file=sys.stderr)
  return injected + list(cli_args)


def configured_sql_runner(
    explicit_runner, profile=None, no_config=False, config_path=None) -> str:
  """Returns the runner for `beam sql`: the flag, else the profile's runner.

  `beam sql` builds a JAR for `direct` or `dataflow` only, so other configured
  runners fall back to `direct` with a warning. The whole profile is validated
  with the same rules as `beam run`.
  """
  if explicit_runner:
    return explicit_runner
  if _is_disabled(no_config):
    return 'direct'
  path = _default_config_path(config_path)
  data = _load_config(path)
  if data is None:
    return 'direct'
  active = _select_profile(data, profile, must_exist=True)
  _validated_profile(data, active, path)
  raw = _profile_options(data, active).get('runner')
  if raw is None:
    return 'direct'
  norm = str(raw).strip().lower()
  if norm.endswith('runner') and norm != 'runner':
    norm = norm[:-len('runner')]
  if norm in ('direct', 'dataflow'):
    print(
        _sanitize_stderr_text(
            f'Using config profile {active!r} ({path}): --runner={norm}'),
        file=sys.stderr)
    return norm
  print(
      _sanitize_stderr_text(
          f'warning: ignoring configured runner {raw!r} from profile '
          f'{active!r}; beam sql supports the direct and dataflow runners, '
          'using direct'),
      file=sys.stderr)
  return 'direct'


# --- Profiles ----------------------------------------------------------------


def _is_disabled(no_config):
  if no_config:
    return True
  return os.environ.get('BEAM_NO_CONFIG',
                        '').strip().lower() in ('1', 'true', 'yes')


def _default_config_path(config_path):
  if config_path:
    return config_path
  env_cfg = os.environ.get('BEAM_CONFIG', '').strip()
  if env_cfg:
    return os.path.expanduser(env_cfg)
  beam_home = os.path.expanduser(os.environ.get('BEAM_HOME', '~/.beam'))
  return os.path.join(beam_home, 'config.yaml')


def _validate_profile_name(name):
  clean = str(name).strip()
  if not _VALID_PROFILE_RE.match(clean):
    raise ConfigError(f'invalid profile name {name!r}', _EXIT_USAGE)
  return clean


def _select_profile(data, explicit_profile, must_exist=False):
  """Returns the profile named by the flag, `BEAM_PROFILE`, or the file.

  With `must_exist`, a profile the user asked for by name (flag or
  `BEAM_PROFILE`) that does not exist is an error rather than an empty
  profile, so a typo like `--profile prdo` cannot silently drop all defaults.
  """
  requested = explicit_profile or os.environ.get('BEAM_PROFILE', '').strip()
  name = _validate_profile_name(
      requested or data.get('active_profile') or 'default')
  profiles = data.get('profiles')
  if must_exist and requested and not (isinstance(profiles, dict) and
                                       name in profiles):
    known = sorted(profiles) if isinstance(profiles, dict) else []
    raise ConfigError(
        f'no such config profile {name!r} (known profiles: '
        f'{", ".join(map(str, known)) or "none"})',
        _EXIT_USAGE)
  return name


def _profile_options(data, profile) -> dict[str, Any]:
  """Returns the profile's `options` mapping, or {} if it is missing."""
  profiles = data.get('profiles')
  entry = profiles.get(profile) if isinstance(profiles, dict) else None
  options = entry.get('options') if isinstance(entry, dict) else None
  return options if isinstance(options, dict) else {}


def _ensure_profile_options(data: dict[str, Any],
                            profile: str) -> dict[str, Any]:
  """Returns the profile's `options` mapping, creating it for writing."""
  profiles = data.setdefault('profiles', {})
  entry = profiles.get(profile)
  if not isinstance(entry, dict):
    entry = {}
    profiles[profile] = entry
  options = entry.get('options')
  if not isinstance(options, dict):
    options = {}
    entry['options'] = options
  return options


def _validated_profile(data, profile, path) -> list[tuple[str, list[str]]]:
  """Validates every saved option and returns `[(dest, flags), ...]`."""
  by_dest, _ = _option_catalog()
  entries = []
  for raw_key, value in _profile_options(data, profile).items():
    key = str(raw_key)
    try:
      dest, polarity = _canonical_dest(key)
      if value is None:
        continue
      coerced = _coerce_value(dest, value, by_dest[dest], polarity)
    except ConfigError as e:
      raise ConfigError(
          f'{e}\n  in profile {profile!r} of {path}; remove it with: '
          f'beam config unset {key} --profile {profile}',
          e.exit_code) from None
    entries.append((dest, _option_to_flags(coerced, by_dest[dest])))
  return entries


# --- Reading and writing the file ---------------------------------------------


def _read_config_text(path) -> str | None:
  """Returns the file's text, or None if it does not exist.

  Opens without following symbolic links and checks the opened file itself,
  so the checks and the read cannot refer to different files.
  """
  if os.path.islink(path):
    raise ConfigError(f'refusing symbolic link config file {path}', _EXIT_USAGE)
  flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(
      os, 'O_BINARY', 0)
  try:
    fd = os.open(path, flags)
  except FileNotFoundError:
    return None
  except OSError as e:
    if e.errno == getattr(errno, 'ELOOP', None):
      raise ConfigError(
          f'refusing symbolic link config file {path}', _EXIT_USAGE) from None
    raise ConfigError(
        f'could not read {path}: {e.strerror or e}', _EXIT_USAGE) from None
  try:
    st = os.fstat(fd)
    if not stat.S_ISREG(st.st_mode):
      raise ConfigError(
          f'config path {path} is not a regular file', _EXIT_USAGE)
    if os.name == 'posix':
      if st.st_uid != os.geteuid():
        raise ConfigError(
            f'refusing config file {path} owned by another user '
            f'(uid {st.st_uid})',
            _EXIT_USAGE)
      mode = stat.S_IMODE(st.st_mode)
      if mode & 0o022:
        raise ConfigError(
            f'refusing group- or world-writable config file {path} '
            f'(mode {oct(mode)}); fix permissions with: chmod 600 {path}',
            _EXIT_USAGE)
  except BaseException:
    os.close(fd)
    raise
  with os.fdopen(fd, 'rb') as f:
    raw = f.read(_MAX_CONFIG_BYTES + 1)
  if len(raw) > _MAX_CONFIG_BYTES:
    raise ConfigError(
        f'config file {path} is larger than {_MAX_CONFIG_BYTES} bytes',
        _EXIT_USAGE,
        is_corrupt=True)
  try:
    return raw.decode('utf-8')
  except UnicodeDecodeError:
    raise ConfigError(
        f'config file {path} is not valid UTF-8 text',
        _EXIT_USAGE,
        is_corrupt=True) from None


def _load_config(path) -> dict[str, Any] | None:
  """Parses the file; returns None if it does not exist."""
  text = _read_config_text(path)
  if text is None:
    return None
  import yaml
  loader = getattr(yaml, 'CSafeLoader', yaml.SafeLoader)
  try:
    # Shared anchors are cheap to load but expensive to walk when every option
    # is validated, so refuse "billion laughs" style files up front. Counts
    # real alias events, not `*` characters.
    aliases = 0
    for event in yaml.parse(text, Loader=loader):
      if isinstance(event, yaml.AliasEvent):
        aliases += 1
        if aliases > 64:
          raise ConfigError(
              f'refusing config file {path} with more than 64 YAML aliases',
              _EXIT_USAGE,
              is_corrupt=True)
    loaded = yaml.load(text, Loader=loader)
  except yaml.YAMLError as e:
    raise ConfigError(
        f'could not parse {path}: {e}', _EXIT_USAGE, is_corrupt=True) from None
  if loaded is None:
    loaded = {}
  if not isinstance(loaded, dict):
    raise ConfigError(
        f'expected a YAML mapping in {path}, got {type(loaded).__name__}',
        _EXIT_USAGE,
        is_corrupt=True)
  if 'profiles' in loaded and not isinstance(loaded['profiles'], dict):
    raise ConfigError(
        f"expected 'profiles' to be a YAML mapping in {path}",
        _EXIT_USAGE,
        is_corrupt=True)
  return loaded


def _load_for_mutation(path: str) -> dict[str, Any]:
  """Loads the file for set/unset/use, refusing files that cannot be parsed.

  An unreadable file is never silently replaced: the user fixes or deletes
  it, or runs `beam config reset`, which keeps a backup.
  """
  try:
    data = _load_config(path)
  except ConfigError as err:
    if not err.is_corrupt:
      raise
    raise ConfigError(
        f'{err}\n  fix or delete {path}, or run `beam config reset` to back '
        'it up and start over',
        err.exit_code) from None
  if data is None:
    data = _fresh_config()
  if not isinstance(data.get('profiles'), dict):
    data['profiles'] = {}
  return data


def _save_config(path, data):
  """Atomically replaces `path` with `data` as a 0600 YAML file."""
  if os.path.islink(path):
    raise ConfigError(f'refusing symbolic link config file {path}', _EXIT_USAGE)
  parent = os.path.dirname(os.path.abspath(path)) or '.'
  _make_config_dir(parent)
  import yaml
  dumper = getattr(yaml, 'CSafeDumper', yaml.SafeDumper)
  tmp_path = None
  try:
    fd, tmp_path = tempfile.mkstemp(
        prefix=f'.tmp_{os.path.basename(path)}_', suffix='.part', dir=parent)
    try:
      os.fchmod(fd, 0o600)
    except (AttributeError, OSError):
      pass  # Windows has no fchmod; the file is private to the user anyway.
    with os.fdopen(fd, 'w', encoding='utf-8') as f:
      yaml.dump(data, f, Dumper=dumper, sort_keys=False)
      f.flush()
      try:
        os.fsync(f.fileno())
      except OSError:
        pass  # Some filesystems do not support fsync; os.replace still runs.
    # Windows refuses to replace a file another process has open; retry
    # briefly instead of failing the command.
    for attempt in range(6):
      try:
        os.replace(tmp_path, path)
        break
      except PermissionError:
        if not _IS_WINDOWS or attempt >= 5:
          raise
        time.sleep(0.01)
    tmp_path = None
  except OSError as e:
    raise ConfigError(
        f'could not write {path}: {e.strerror or e}', _EXIT_USAGE) from None
  finally:
    if tmp_path and os.path.exists(tmp_path):
      try:
        os.remove(tmp_path)
      except OSError:
        pass


# --- Option names and values ---------------------------------------------------


def _validate_key_syntax(raw_option: str) -> str:
  stripped = str(raw_option).strip().lstrip('-')
  if not _VALID_KEY_RE.match(stripped):
    raise ConfigError(f'invalid option name {raw_option!r}', _EXIT_USAGE)
  return stripped


def _canonical_dest(raw_option) -> tuple[str, bool | None]:
  """Maps an option name or flag to `(dest, polarity)`, or raises.

  Only built-in `PipelineOptions` are accepted; names that hold secrets and
  `_REFUSED_OPTIONS` are rejected, whichever alias spells them.
  """
  stripped = _validate_key_syntax(raw_option)
  if _SECRET_KEY_RE.search(stripped):
    raise ConfigError(
        f'refusing to store secret option {stripped!r} in plain-text config; '
        'use credentials providers or environment variables instead',
        _EXIT_USAGE)
  by_dest, by_flag = _option_catalog()
  entry = by_flag.get(stripped)
  if entry is None:
    matches = difflib.get_close_matches(
        stripped.replace('-', '_'), by_flag.keys(), n=1, cutoff=0.75)
    hint = f' (did you mean {matches[0]!r}?)' if matches else ''
    raise ConfigError(
        f'unknown pipeline option {stripped!r}{hint}; beam config only '
        'stores built-in Beam pipeline options',
        _EXIT_USAGE)
  dest, polarity = entry
  if dest in _REFUSED_OPTIONS:
    raise ConfigError(
        f'refusing code-loading or test-only option {stripped!r} in default '
        'config; pass it explicitly on the command line',
        _EXIT_USAGE)
  return dest, polarity


def _parse_bool(raw, option_name):
  lowered = str(raw).strip().lower()
  if lowered in ('true', '1', 'yes'):
    return True
  if lowered in ('false', '0', 'no'):
    return False
  raise ConfigError(
      f'option {option_name!r} expects true or false, got {raw!r}', _EXIT_USAGE)


def _coerce_value(dest, value, meta: _OptionMeta, polarity):
  """Checks `value` against the option's definition and normalizes it.

  Booleans accept YAML booleans or true/false/yes/no/1/0 strings (so a quoted
  "false" stays false); a negated flag name (`no_use_public_ips`) inverts the
  value. List options accept a list or a comma-separated string. Every other
  option takes exactly one string or number.
  """
  if meta.is_bool:
    if isinstance(value, bool):
      parsed = value
    elif isinstance(value, (str, int)) and not isinstance(value, float):
      parsed = _parse_bool(value, dest)
    else:
      raise ConfigError(
          f'option {dest!r} expects true or false, got {value!r}', _EXIT_USAGE)
    return (not parsed) if polarity is False else parsed

  def scalar(item):
    if isinstance(item, bool) or not isinstance(item, (str, int, float)):
      raise ConfigError(
          f'option {dest!r} expects a string or number, got '
          f'{type(item).__name__} {item!r}',
          _EXIT_USAGE)
    text = str(item)
    _validate_option_value(dest, text)
    return item

  if meta.is_comma_list or meta.is_append_list:
    if isinstance(value, str):
      items = [item.strip() for item in value.split(',') if item.strip()]
    elif isinstance(value, list):
      items = value
    else:
      items = [value]
    return [str(scalar(item)) for item in items]

  if isinstance(value, list):
    raise ConfigError(
        f'option {dest!r} takes a single value, got a list', _EXIT_USAGE)
  return scalar(value)


def _validate_option_value(option_key: str, text: str) -> None:
  """Refuses control characters and anything that looks like a credential."""
  if any(c in text for c in ('\x00', '\r', '\n')):
    raise ConfigError(
        'control or newline characters are not allowed in config option values',
        _EXIT_USAGE)
  if _INLINE_URI_CREDENTIALS_RE.search(text):
    raise ConfigError(
        f'refusing inline URI credentials in config option {option_key!r}; '
        'use credentials providers or environment variables instead',
        _EXIT_USAGE)
  for part in _KEY_VALUE_SPLIT_RE.split(text):
    if '=' in part:
      lhs = part.split('=', 1)[0].strip()
      if _SECRET_KEY_RE.search(lhs):
        raise ConfigError(
            f'refusing inline secret {lhs!r} in config option '
            f'{option_key!r}',
            _EXIT_USAGE)
  if _SECRET_VALUE_TOKEN_RE.search(text):
    raise ConfigError(
        f'refusing to store a credential token in config option '
        f'{option_key!r}; use credentials providers or environment variables '
        'instead',
        _EXIT_USAGE)


def _parse_key_value(raw_option, raw_value):
  """Validates `beam config set OPTION VALUE` and returns `(dest, value)`."""
  dest, polarity = _canonical_dest(raw_option)
  meta = _option_catalog()[0][dest]
  return dest, _coerce_value(dest, raw_value, meta, polarity)


def _overridden_dests(cli_args) -> set[str]:
  """Returns the dests that `cli_args` set explicitly (any spelling)."""
  _, by_flag = _option_catalog()
  overridden: set[str] = set()
  for token in cli_args:
    if not token.startswith('--') or token == '--':
      continue
    flag_name = token[2:].split('=', 1)[0]
    entry = by_flag.get(flag_name)
    overridden.add(entry[0] if entry else flag_name)
  return overridden


def _option_to_flags(value, meta: _OptionMeta) -> list[str]:
  """Serializes a coerced value into the flags `PipelineOptions` parses."""
  if meta.is_bool:
    flag = meta.true_flag if value else meta.false_flag
    return [flag] if flag else []
  flag = meta.primary_flag or f'--{meta.dest}'
  if isinstance(value, list):
    if meta.is_comma_list:
      return [f'{flag}={",".join(value)}']
    return [f'{flag}={v}' for v in value]
  return [f'{flag}={value}']
