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
import threading
import unittest

import mock

from apache_beam.internal.gcp import auth
from apache_beam.options.pipeline_options import GoogleCloudOptions
from apache_beam.options.pipeline_options import PipelineOptions

try:
  import google.auth as gauth
  import google_auth_httplib2  # pylint: disable=unused-import
except ImportError:
  gauth = None  # type: ignore


class MockLoggingHandler(logging.Handler):
  """Mock logging handler to check for expected logs."""
  def __init__(self, *args, **kwargs):
    self.reset()
    logging.Handler.__init__(self, *args, **kwargs)

  def emit(self, record):
    self.messages[record.levelname.lower()].append(record.getMessage())

  def reset(self):
    self.messages = {
        'debug': [],
        'info': [],
        'warning': [],
        'error': [],
        'critical': [],
    }


@unittest.skipIf(gauth is None, 'Google Auth dependencies are not installed')
class AuthTest(unittest.TestCase):
  def setUp(self):
    auth._Credentials._clear_cache()

  def tearDown(self):
    auth._Credentials._clear_cache()

  @mock.patch('google.auth.default')
  def test_auth_with_retrys(self, unused_mock_arg):
    pipeline_options = PipelineOptions()
    pipeline_options.view_as(
        GoogleCloudOptions).impersonate_service_account = False

    credentials = ('creds', 1)

    self.is_called = False

    def side_effect(scopes=None):
      if self.is_called:
        return credentials
      else:
        self.is_called = True
        raise IOError('Failed')

    google_auth_mock = mock.MagicMock()
    gauth.default = google_auth_mock
    google_auth_mock.side_effect = side_effect

    # _Credentials caches the actual credentials.
    # This resets it for idempotent tests.
    if auth._Credentials._credentials_init:
      auth._Credentials._credentials_init = False
      auth._Credentials._credentials = None

    returned_credentials = auth.get_service_credentials(pipeline_options)

    # _Credentials caches the actual credentials.
    # This resets it for idempotent tests.
    if auth._Credentials._credentials_init:
      auth._Credentials._credentials_init = False
      auth._Credentials._credentials = None

    self.assertEqual('creds', returned_credentials._google_auth_credentials)

  @mock.patch(
      'apache_beam.internal.gcp.auth._Credentials._get_credentials_with_retrys')
  def test_auth_with_retrys_always_fail(self, unused_mock_arg):
    pipeline_options = PipelineOptions()
    pipeline_options.view_as(
        GoogleCloudOptions).impersonate_service_account = False

    loggerHandler = MockLoggingHandler()

    auth._LOGGER.addHandler(loggerHandler)

    #Remove call to retrying method, as otherwise test takes ~10 minutes to run
    def raise_(scopes=None):
      raise IOError('Failed')

    retry_auth_mock = mock.MagicMock()
    auth._Credentials._get_credentials_with_retrys = retry_auth_mock
    retry_auth_mock.side_effect = raise_

    # _Credentials caches the actual credentials.
    # This resets it for idempotent tests.
    if auth._Credentials._credentials_init:
      auth._Credentials._credentials_init = False
      auth._Credentials._credentials = None

    returned_credentials = auth.get_service_credentials(pipeline_options)

    self.assertEqual(None, returned_credentials)
    self.assertEqual([
        'Unable to find default credentials to use: Failed\n'
        'Connecting anonymously. This is expected if no credentials are '
        'needed to access GCP resources.'
    ],
                     loggerHandler.messages.get('warning'))

    # _Credentials caches the actual credentials.
    # This resets it for idempotent tests.
    if auth._Credentials._credentials_init:
      auth._Credentials._credentials_init = False
      auth._Credentials._credentials = None

    auth._LOGGER.removeHandler(loggerHandler)

  @mock.patch('google.auth.impersonated_credentials.Credentials')
  @mock.patch('google.auth.default')
  def test_credentials_cached_separately_by_impersonation(
      self, mock_default, mock_impersonated):
    base_creds = mock.MagicMock(name='base_creds')
    imp_creds_1 = mock.MagicMock(name='imp_creds_1')
    imp_creds_2 = mock.MagicMock(name='imp_creds_2')
    mock_default.return_value = (base_creds, 'test-project')
    mock_impersonated.side_effect = [imp_creds_1, imp_creds_2]

    default_options = PipelineOptions()
    imp_options_1 = PipelineOptions([
        '--impersonate_service_account='
        'impersonated@project.iam.gserviceaccount.com'
    ])
    imp_options_2 = PipelineOptions([
        '--impersonate_service_account='
        'delegate@project.iam.gserviceaccount.com,'
        'target@project.iam.gserviceaccount.com'
    ])

    creds_default = auth.get_service_credentials(default_options)
    self.assertIs(creds_default.get_google_auth_credentials(), base_creds)
    self.assertEqual(mock_default.call_count, 1)
    mock_impersonated.assert_not_called()

    # Subsequent call with impersonation must not reuse unimpersonated ADC.
    creds_imp_1 = auth.get_service_credentials(imp_options_1)
    self.assertIs(creds_imp_1.get_google_auth_credentials(), imp_creds_1)
    self.assertEqual(mock_default.call_count, 2)
    mock_impersonated.assert_called_once_with(
        source_credentials=base_creds,
        target_principal='impersonated@project.iam.gserviceaccount.com',
        delegates=[],
        target_scopes=GoogleCloudOptions.OAUTH_SCOPES,
    )

    # Repeated lookups for either option set hit the cache.
    self.assertIs(auth.get_service_credentials(default_options), creds_default)
    self.assertIs(auth.get_service_credentials(imp_options_1), creds_imp_1)
    self.assertEqual(mock_default.call_count, 2)
    self.assertEqual(mock_impersonated.call_count, 1)

    # Different delegation chain gets its own cache entry.
    creds_imp_2 = auth.get_service_credentials(imp_options_2)
    self.assertIs(creds_imp_2.get_google_auth_credentials(), imp_creds_2)
    self.assertEqual(mock_impersonated.call_count, 2)
    self.assertEqual(
        mock_impersonated.call_args_list[1].kwargs['target_principal'],
        'target@project.iam.gserviceaccount.com')
    self.assertEqual(
        mock_impersonated.call_args_list[1].kwargs['delegates'],
        ['delegate@project.iam.gserviceaccount.com'])

  @mock.patch('google.auth.default')
  def test_credentials_cached_separately_by_oauth_scopes(self, mock_default):
    creds_a = mock.MagicMock(name='creds_a')
    creds_b = mock.MagicMock(name='creds_b')
    mock_default.side_effect = [(creds_a, 'proj'), (creds_b, 'proj')]

    opts_a = PipelineOptions()
    opts_a.view_as(GoogleCloudOptions).gcp_oauth_scopes = ['scope-a']
    opts_b = PipelineOptions()
    opts_b.view_as(GoogleCloudOptions).gcp_oauth_scopes = ['scope-b']

    res_a = auth.get_service_credentials(opts_a)
    res_b = auth.get_service_credentials(opts_b)

    self.assertIs(res_a.get_google_auth_credentials(), creds_a)
    self.assertIs(res_b.get_google_auth_credentials(), creds_b)
    self.assertIs(auth.get_service_credentials(opts_a), res_a)
    self.assertIs(auth.get_service_credentials(opts_b), res_b)
    self.assertEqual(mock_default.call_count, 2)

  @mock.patch('google.auth.default')
  def test_legacy_credentials_init_reset_clears_cache(self, mock_default):
    creds_1 = mock.MagicMock(name='creds_1')
    creds_2 = mock.MagicMock(name='creds_2')
    mock_default.side_effect = [(creds_1, 'proj'), (creds_2, 'proj')]

    opts = PipelineOptions()
    first = auth.get_service_credentials(opts)
    self.assertIs(first.get_google_auth_credentials(), creds_1)

    auth._Credentials._credentials_init = False
    auth._Credentials._credentials = None

    second = auth.get_service_credentials(opts)
    self.assertIs(second.get_google_auth_credentials(), creds_2)
    self.assertEqual(mock_default.call_count, 2)

  @mock.patch('google.auth.default')
  def test_legacy_direct_credentials_injection(self, mock_default):
    injected = mock.MagicMock(name='injected')
    auth._Credentials._credentials = injected
    auth._Credentials._credentials_init = True

    self.assertIs(auth.get_service_credentials(PipelineOptions()), injected)
    mock_default.assert_not_called()

  @mock.patch('google.auth.impersonated_credentials.Credentials')
  @mock.patch('google.auth.default')
  def test_credentials_cache_eviction(self, mock_default, mock_impersonated):
    mock_default.return_value = (mock.MagicMock(name='base'), 'proj')
    mock_impersonated.side_effect = [
        mock.MagicMock(name=f'imp_{i}') for i in range(4)
    ]

    with mock.patch.object(auth._Credentials, '_MAX_CACHE_SIZE', 2):
      opts_1 = PipelineOptions(['--impersonate_service_account=sa1@proj'])
      opts_2 = PipelineOptions(['--impersonate_service_account=sa2@proj'])
      opts_3 = PipelineOptions(['--impersonate_service_account=sa3@proj'])

      first = auth.get_service_credentials(opts_1)
      second = auth.get_service_credentials(opts_2)
      # Touch opts_1 so opts_2 becomes LRU.
      self.assertIs(auth.get_service_credentials(opts_1), first)
      third = auth.get_service_credentials(opts_3)

      self.assertEqual(len(auth._Credentials._credentials_cache), 2)
      self.assertIs(auth.get_service_credentials(opts_1), first)
      self.assertIs(auth.get_service_credentials(opts_3), third)
      # opts_2 was evicted and must be re-fetched.
      refetched_second = auth.get_service_credentials(opts_2)
      self.assertIsNot(refetched_second, second)
      self.assertEqual(mock_impersonated.call_count, 4)

  @mock.patch('google.auth.default')
  def test_legacy_direct_credentials_injection_after_populated_cache(
      self, mock_default):
    cached = mock.MagicMock(name='cached')
    mock_default.return_value = (cached, 'proj')

    opts = PipelineOptions()
    first = auth.get_service_credentials(opts)
    self.assertIs(first.get_google_auth_credentials(), cached)

    injected = mock.MagicMock(name='injected')
    auth._Credentials._credentials = injected
    auth._Credentials._credentials_init = True

    self.assertIs(auth.get_service_credentials(opts), injected)
    self.assertEqual(mock_default.call_count, 1)

  @mock.patch('google.auth.default')
  def test_falsy_impersonation_values_share_cache_entry(self, mock_default):
    creds = mock.MagicMock(name='creds')
    mock_default.return_value = (creds, 'proj')

    opts_none = PipelineOptions()
    opts_none.view_as(GoogleCloudOptions).impersonate_service_account = None
    opts_empty = PipelineOptions()
    opts_empty.view_as(GoogleCloudOptions).impersonate_service_account = ''
    opts_false = PipelineOptions()
    opts_false.view_as(GoogleCloudOptions).impersonate_service_account = False

    first = auth.get_service_credentials(opts_none)
    self.assertIs(auth.get_service_credentials(opts_empty), first)
    self.assertIs(auth.get_service_credentials(opts_false), first)
    self.assertEqual(mock_default.call_count, 1)

  @mock.patch('google.auth.default')
  def test_scopes_normalization_none_empty_and_bare_str(self, mock_default):
    creds_none = mock.MagicMock(name='creds_none')
    creds_empty = mock.MagicMock(name='creds_empty')
    creds_str = mock.MagicMock(name='creds_str')
    creds_list = mock.MagicMock(name='creds_list')
    mock_default.side_effect = [
        (creds_none, 'proj'),
        (creds_empty, 'proj'),
        (creds_str, 'proj'),
        (creds_list, 'proj'),
    ]

    opts_none = PipelineOptions()
    opts_none.view_as(GoogleCloudOptions).gcp_oauth_scopes = None
    opts_empty = PipelineOptions()
    opts_empty.view_as(GoogleCloudOptions).gcp_oauth_scopes = []
    opts_str = PipelineOptions()
    opts_str.view_as(GoogleCloudOptions).gcp_oauth_scopes = 'scope-a'
    opts_list = PipelineOptions()
    opts_list.view_as(GoogleCloudOptions).gcp_oauth_scopes = ['scope-a']

    res_none = auth.get_service_credentials(opts_none)
    res_empty = auth.get_service_credentials(opts_empty)
    res_str = auth.get_service_credentials(opts_str)
    res_list = auth.get_service_credentials(opts_list)

    self.assertIs(res_none.get_google_auth_credentials(), creds_none)
    self.assertIs(res_empty.get_google_auth_credentials(), creds_empty)
    self.assertIs(res_str.get_google_auth_credentials(), creds_str)
    self.assertIs(res_list.get_google_auth_credentials(), creds_list)
    self.assertIs(auth.get_service_credentials(opts_none), res_none)
    self.assertIs(auth.get_service_credentials(opts_empty), res_empty)
    self.assertIs(auth.get_service_credentials(opts_str), res_str)
    self.assertIs(auth.get_service_credentials(opts_list), res_list)
    self.assertEqual(mock_default.call_count, 4)

  @mock.patch('google.auth.default')
  def test_iterator_scopes_not_exhausted_and_uncached(self, mock_default):
    observed_scopes = []

    def fake_default(scopes=None):
      observed_scopes.append(list(scopes))
      return (mock.MagicMock(name='creds'), 'proj')

    mock_default.side_effect = fake_default

    opts = PipelineOptions()
    opts.view_as(GoogleCloudOptions).gcp_oauth_scopes = iter(['scope-1'])

    result = auth.get_service_credentials(opts)
    self.assertIsNotNone(result)
    self.assertEqual(observed_scopes, [['scope-1']])
    self.assertEqual(len(auth._Credentials._credentials_cache), 0)

  @mock.patch(
      'apache_beam.internal.gcp.auth._Credentials._get_credentials_with_retrys',
      side_effect=AttributeError('invalid options'))
  def test_invalid_pipeline_options_returns_none(self, mock_get_creds):
    self.assertIsNone(auth.get_service_credentials(None))
    # Subsequent call hits cache without triggering retries again.
    self.assertIsNone(auth.get_service_credentials(None))
    self.assertEqual(mock_get_creds.call_count, 1)

    # Unhashable options use _UNCACHEABLE_KEY and do not alias None.
    unhashable_opts = PipelineOptions()
    unhashable_opts.view_as(GoogleCloudOptions).gcp_oauth_scopes = [['nested']]
    self.assertIsNone(auth.get_service_credentials(unhashable_opts))
    self.assertEqual(mock_get_creds.call_count, 2)

  @mock.patch('google.auth.impersonated_credentials.Credentials')
  @mock.patch('google.auth.default')
  def test_fetch_releases_lock_and_respects_concurrent_clear(
      self, mock_default, mock_impersonated):
    base_creds = mock.MagicMock(name='base_creds')
    imp_creds = mock.MagicMock(name='imp_creds')
    mock_default.return_value = (base_creds, 'proj')

    default_opts = PipelineOptions()
    imp_opts = PipelineOptions(['--impersonate_service_account=sa@proj'])
    cached_default = auth.get_service_credentials(default_opts)

    entered_fetch = threading.Event()
    release_fetch = threading.Event()

    def slow_impersonate(**unused_kwargs):
      entered_fetch.set()
      release_fetch.wait(timeout=5)
      return imp_creds

    mock_impersonated.side_effect = slow_impersonate

    result_holder = []

    def worker():
      result_holder.append(auth.get_service_credentials(imp_opts))

    thread = threading.Thread(target=worker)
    thread.start()
    self.assertTrue(entered_fetch.wait(timeout=5))

    # Concurrent cache hit for unrelated key must not block on in-flight fetch.
    self.assertIs(auth.get_service_credentials(default_opts), cached_default)

    # Clearing the cache while fetch is in flight prevents stale repopulation.
    auth._Credentials._clear_cache()
    release_fetch.set()
    thread.join(timeout=5)

    self.assertEqual(len(result_holder), 1)
    self.assertIs(result_holder[0].get_google_auth_credentials(), imp_creds)
    self.assertEqual(len(auth._Credentials._credentials_cache), 0)
    self.assertFalse(auth._Credentials._credentials_init)

  @mock.patch('google.auth.impersonated_credentials.Credentials')
  @mock.patch('google.auth.default')
  def test_concurrent_cold_start_fetches_both_cached(
      self, mock_default, mock_impersonated):
    base_creds = mock.MagicMock(name='base_creds')
    imp_creds_a = mock.MagicMock(name='imp_creds_a')
    imp_creds_b = mock.MagicMock(name='imp_creds_b')
    mock_default.return_value = (base_creds, 'proj')

    opts_a = PipelineOptions(['--impersonate_service_account=sa-a@proj'])
    opts_b = PipelineOptions(['--impersonate_service_account=sa-b@proj'])

    entered_a = threading.Event()
    release_a = threading.Event()

    def slow_impersonate(**kwargs):
      if kwargs['target_principal'] == 'sa-a@proj':
        entered_a.set()
        release_a.wait(timeout=5)
        return imp_creds_a
      return imp_creds_b

    mock_impersonated.side_effect = slow_impersonate

    results = {}

    def fetch_a():
      results['a'] = auth.get_service_credentials(opts_a)

    thread_a = threading.Thread(target=fetch_a)
    thread_a.start()
    self.assertTrue(entered_a.wait(timeout=5))

    # Concurrent cold-start fetch on another key must not invalidate thread A.
    results['b'] = auth.get_service_credentials(opts_b)
    release_a.set()
    thread_a.join(timeout=5)

    self.assertIs(results['a'].get_google_auth_credentials(), imp_creds_a)
    self.assertIs(results['b'].get_google_auth_credentials(), imp_creds_b)
    self.assertTrue(auth._Credentials._credentials_init)
    # Both keys must be cached so subsequent lookups do not re-fetch.
    self.assertIs(auth.get_service_credentials(opts_a), results['a'])
    self.assertIs(auth.get_service_credentials(opts_b), results['b'])
    self.assertEqual(mock_impersonated.call_count, 2)


if __name__ == '__main__':
  unittest.main()
