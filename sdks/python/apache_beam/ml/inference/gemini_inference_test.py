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

import base64
import contextlib
import os
import sys
import threading
import time
import types as stdlib_types
import unittest
import zlib
from unittest import mock

import apache_beam as beam
from apache_beam.internal import pickler
from apache_beam.ml.inference.base import RunInference
from apache_beam.ml.inference.gemini_inference import GeminiModelHandler
from apache_beam.ml.inference.gemini_inference import _retry_on_appropriate_service_error
from apache_beam.ml.inference.gemini_inference import generate_from_string
from apache_beam.ml.inference.gemini_inference import generate_image_from_strings_and_images
from apache_beam.testing import test_utils
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.utils.secret import GcpSecret
from apache_beam.utils.secret import Secret

# pylint: disable=ungrouped-imports
try:
  from google.genai import errors
  from google.genai import types
except ImportError:
  # Only tests that instantiate google.genai types directly are skipped.
  # google-genai is not needed for constructing pipelines or for tests that
  # replace google.genai with a fake module.
  errors = None
  types = None

_GEMINI_NOT_INSTALLED = 'Gemini dependencies are not installed'
_TEST_MODEL = 'gemini-model-123'
_TEST_SECRET_VERSION = 'projects/my-project/secrets/gemini-key/versions/1'


class _FakeSecret(Secret):
  """A Secret with a fixed value, which counts how often it was read."""
  def __init__(self, value: bytes):
    super().__init__()
    self._value = value
    self.reads = 0

  def get_secret_bytes(self) -> bytes:
    self.reads += 1
    return self._value


def _uncompressed_pickle(obj) -> bytes:
  """Returns obj pickled by pickler.dumps(), decompressed for inspection."""
  return zlib.decompress(base64.b64decode(pickler.dumps(obj, use_zlib=True)))


@contextlib.contextmanager
def _fake_genai_module():
  """Replaces google.genai with a fake module whose Client/HttpOptions are mocks."""
  fake_types = stdlib_types.ModuleType('google.genai.types')
  fake_types.HttpOptions = mock.MagicMock(name='HttpOptions')
  fake_genai = stdlib_types.ModuleType('google.genai')
  fake_genai.Client = mock.MagicMock(name='Client')
  fake_genai.types = fake_types
  with test_utils.block_imports('google.genai'):
    google_pkg = sys.modules.get('google')
    had_attr = google_pkg is not None and hasattr(google_pkg, 'genai')
    prev_attr = getattr(google_pkg, 'genai', None) if had_attr else None
    sys.modules['google.genai'] = fake_genai
    sys.modules['google.genai.types'] = fake_types
    if google_pkg is not None:
      setattr(google_pkg, 'genai', fake_genai)
    try:
      yield fake_genai
    finally:
      sys.modules.pop('google.genai', None)
      sys.modules.pop('google.genai.types', None)
      current_google = sys.modules.get('google')
      if current_google is not None:
        if had_attr:
          setattr(current_google, 'genai', prev_attr)
        elif hasattr(current_google, 'genai'):
          delattr(current_google, 'genai')


def _make_response(text):
  if types is None:
    return stdlib_types.SimpleNamespace(text=text)
  return types.GenerateContentResponse(
      candidates=[
          types.Candidate(
              content=types.Content(
                  role='model', parts=[types.Part(text=text)]))
      ])


def _make_mock_client() -> mock.MagicMock:
  client = mock.MagicMock()
  client.models.generate_content = mock.MagicMock()
  return client


def _echo_contents(**kwargs):
  """Returns a fake response derived from the request's contents.

  Requests within a batch are issued concurrently, so call order is
  nondeterministic; keying the response on the request contents lets tests
  check that results are returned in batch order.
  """
  return _make_response(f"answer for: {kwargs['contents']}")


def _fake_request_fn(model_name, batch, model, inference_args):
  return [_make_response(f'answer for: {prompt}') for prompt in batch]


def _env_var_request_fn(model_name, batch, model, inference_args):
  """A picklable request function that returns the value of FOO."""
  return [os.environ.get('FOO') for _ in batch]


class RetryOnClientErrorTest(unittest.TestCase):
  @unittest.skipIf(errors is None, _GEMINI_NOT_INSTALLED)
  def test_retry_on_client_error_positive(self):
    e = errors.APIError(code=429, response_json={})
    self.assertTrue(_retry_on_appropriate_service_error(e))

  @unittest.skipIf(errors is None, _GEMINI_NOT_INSTALLED)
  def test_retry_on_client_error_negative(self):
    e = errors.APIError(code=404, response_json={})
    self.assertFalse(_retry_on_appropriate_service_error(e))

  @unittest.skipIf(errors is None, _GEMINI_NOT_INSTALLED)
  def test_retry_on_server_error(self):
    e = errors.APIError(code=501, response_json={})
    self.assertTrue(_retry_on_appropriate_service_error(e))

  def test_retry_returns_false_without_google_genai(self):
    with test_utils.block_imports('google.genai'):
      self.assertFalse(_retry_on_appropriate_service_error(RuntimeError('err')))


class ModelHandlerArgConditions(unittest.TestCase):
  def test_max_batch_weight_requires_element_size_fn(self):
    with self.assertRaisesRegex(ValueError,
                                "max_batch_weight requires element_size_fn"):
      GeminiModelHandler(
          model_name="gemini-model-123",
          request_fn=generate_from_string,
          api_key="123456789",
          max_batch_weight=100)

  def test_max_batch_weight_cannot_combine_with_length_batching(self):
    with self.assertRaisesRegex(
        ValueError, "cannot be combined with length-based batching"):
      GeminiModelHandler(
          model_name="gemini-model-123",
          request_fn=generate_from_string,
          api_key="123456789",
          max_batch_weight=100,
          element_size_fn=len,
          batch_length_fn=len)

  def test_batch_bucket_boundaries_require_batch_length_fn(self):
    with self.assertRaisesRegex(
        ValueError, "batch_bucket_boundaries requires batch_length_fn"):
      GeminiModelHandler(
          model_name="gemini-model-123",
          request_fn=generate_from_string,
          api_key="123456789",
          batch_bucket_boundaries=[16, 32])

  def test_all_params_set(self):
    self.assertRaises(
        ValueError,
        GeminiModelHandler,
        model_name="gemini-model-123",
        request_fn=generate_from_string,
        api_key="123456789",
        project="testproject",
        location="us-central1",
    )

  def test_missing_vertex_location_param(self):
    self.assertRaises(
        ValueError,
        GeminiModelHandler,
        model_name="gemini-model-123",
        request_fn=generate_from_string,
        project="testproject",
    )

  def test_missing_vertex_project_param(self):
    self.assertRaises(
        ValueError,
        GeminiModelHandler,
        model_name="gemini-model-123",
        request_fn=generate_from_string,
        location="us-central1",
    )

  def test_missing_all_params(self):
    self.assertRaises(
        ValueError,
        GeminiModelHandler,
        model_name="gemini-model-123",
        request_fn=generate_from_string,
    )

  def test_default_max_batch_size(self):
    handler = GeminiModelHandler(
        model_name="gemini-model-123",
        request_fn=generate_from_string,
        api_key="123456789")
    self.assertEqual(handler.batch_elements_kwargs(), {'max_batch_size': 32})

  def test_default_max_batch_size_is_not_below_min_batch_size(self):
    handler = GeminiModelHandler(
        model_name="gemini-model-123",
        request_fn=generate_from_string,
        api_key="123456789",
        min_batch_size=64)
    self.assertEqual(
        handler.batch_elements_kwargs(), {
            'min_batch_size': 64, 'max_batch_size': 64
        })

  def test_no_default_max_batch_size_when_size_is_element_size_fn(self):
    # Without max_batch_weight, max_batch_size is counted in element_size_fn
    # units, so a default of 32 would mean 32 characters here.
    handler = GeminiModelHandler(
        model_name="gemini-model-123",
        request_fn=generate_from_string,
        api_key="123456789",
        element_size_fn=len)
    self.assertEqual(handler.batch_elements_kwargs(), {'element_size_fn': len})

  def test_default_max_batch_size_with_max_batch_weight(self):
    handler = GeminiModelHandler(
        model_name="gemini-model-123",
        request_fn=generate_from_string,
        api_key="123456789",
        element_size_fn=len,
        max_batch_weight=1000)
    self.assertEqual(
        handler.batch_elements_kwargs(), {
            'max_batch_size': 32,
            'max_batch_weight': 1000,
            'element_size_fn': len
        })

  def test_no_default_max_batch_size_with_custom_request_fn(self):
    # A custom request_fn may send the whole batch in one request.
    handler = GeminiModelHandler(
        model_name="gemini-model-123",
        request_fn=_fake_request_fn,
        api_key="123456789")
    self.assertEqual(handler.batch_elements_kwargs(), {})

  def test_api_key_and_api_key_secret_mutually_exclusive(self):
    with self.assertRaisesRegex(
        ValueError, 'Only one of api_key and api_key_secret can be set'):
      GeminiModelHandler(
          model_name=_TEST_MODEL,
          request_fn=generate_from_string,
          api_key='123456789',
          api_key_secret=_TEST_SECRET_VERSION)

  def test_api_key_secret_and_vertex_params_mutually_exclusive(self):
    with self.assertRaisesRegex(ValueError,
                                'project and location must be None'):
      GeminiModelHandler(
          model_name=_TEST_MODEL,
          request_fn=generate_from_string,
          project='testproject',
          location='us-central1',
          api_key_secret=_TEST_SECRET_VERSION)

  def test_invalid_api_key_secret_does_not_leak_value(self):
    with self.assertRaises(ValueError) as ctx:
      GeminiModelHandler(
          model_name=_TEST_MODEL,
          request_fn=generate_from_string,
          api_key_secret='super-secret-raw-key')
    self.assertNotIn('super-secret-raw-key', str(ctx.exception))


class TestGeminiModelHandler(unittest.TestCase):
  def test_create_client_with_vertex_ai(self):
    with _fake_genai_module() as fake_genai:
      handler = GeminiModelHandler(
          model_name="gemini-pro",
          request_fn=generate_from_string,
          project="test-project",
          location="us-central1")
      handler.create_client()
      fake_genai.Client.assert_called_once_with(
          vertexai=True, project="test-project", location="us-central1")

  def test_create_client_with_flex_api(self):
    with _fake_genai_module() as fake_genai:
      handler = GeminiModelHandler(
          model_name="gemini-pro",
          request_fn=generate_from_string,
          project="test-project",
          location="us-central1",
          use_vertex_flex_api=True)
      handler.create_client()
      fake_genai.types.HttpOptions.assert_called_once_with(
          api_version="v1",
          headers={"X-Vertex-AI-LLM-Request-Type": "flex"},
          timeout=600000,
      )
      fake_genai.Client.assert_called_once_with(
          vertexai=True,
          project="test-project",
          location="us-central1",
          http_options=fake_genai.types.HttpOptions.return_value)

  def test_create_client_with_api_key(self):
    with _fake_genai_module() as fake_genai:
      handler = GeminiModelHandler(
          model_name="gemini-pro",
          request_fn=generate_from_string,
          api_key="test-key-123")
      handler.create_client()
      fake_genai.Client.assert_called_once_with(api_key="test-key-123")

  def test_create_client_with_api_key_secret_object(self):
    secret = _FakeSecret(b'secret-gemini-key\n')
    handler = GeminiModelHandler(
        model_name=_TEST_MODEL,
        request_fn=generate_from_string,
        api_key_secret=secret)
    self.assertEqual(secret.reads, 0)
    with _fake_genai_module() as fake_genai:
      handler.create_client()
      fake_genai.Client.assert_called_once_with(api_key='secret-gemini-key')
    self.assertEqual(secret.reads, 1)

  def test_create_client_with_gcp_secret_resource_name(self):
    with mock.patch.object(
        GcpSecret, 'get_secret_bytes',
        return_value=b'secret-from-gcp\n') as get_secret_bytes:
      handler = GeminiModelHandler(
          model_name=_TEST_MODEL,
          request_fn=generate_from_string,
          api_key_secret='projects/my-project/secrets/gemini-key')
      self.assertIsInstance(handler.api_key_secret, GcpSecret)
      self.assertEqual(
          handler.api_key_secret._version_name,
          'projects/my-project/secrets/gemini-key/versions/latest')
      get_secret_bytes.assert_not_called()
      # Serializing the handler must not fetch or embed the secret value.
      self.assertNotIn(b'secret-from-gcp', _uncompressed_pickle(handler))
      get_secret_bytes.assert_not_called()
      with _fake_genai_module() as fake_genai:
        handler.create_client()
        fake_genai.Client.assert_called_once_with(api_key='secret-from-gcp')
      get_secret_bytes.assert_called_once()

  def test_create_client_with_empty_api_key_secret_raises(self):
    handler = GeminiModelHandler(
        model_name=_TEST_MODEL,
        request_fn=generate_from_string,
        api_key_secret=_FakeSecret(b'  \n'))
    with _fake_genai_module():
      with self.assertRaisesRegex(ValueError, 'empty string'):
        handler.create_client()

  def test_create_client_without_google_genai_raises_clear_error(self):
    handler = GeminiModelHandler(
        model_name=_TEST_MODEL,
        request_fn=generate_from_string,
        project='test-project',
        location='us-central1')
    with test_utils.block_imports('google.genai'):
      with self.assertRaisesRegex(ImportError, 'pip install google-genai'):
        handler.create_client()

  def test_construct_and_pickle_without_google_genai_or_pillow(self):
    with test_utils.block_imports('google.genai', 'PIL') as attempted_imports:
      handler = GeminiModelHandler(
          model_name=_TEST_MODEL,
          request_fn=generate_from_string,
          project='test-project',
          location='us-central1')
      _ = pickler.loads(pickler.dumps(handler))
    self.assertEqual(attempted_imports, [])


class GenerateFromStringTest(unittest.TestCase):
  def test_sends_each_prompt_as_its_own_request(self):
    client = _make_mock_client()
    client.models.generate_content.side_effect = _echo_contents
    results = generate_from_string(_TEST_MODEL, ['hello', 'world'], client, {})
    self.assertEqual([r.text for r in results],
                     ['answer for: hello', 'answer for: world'])
    self.assertEqual(client.models.generate_content.call_count, 2)
    calls = client.models.generate_content.call_args_list
    self.assertCountEqual([c.kwargs['contents'] for c in calls],
                          ['hello', 'world'])
    for c in calls:
      self.assertEqual(c.kwargs['model'], _TEST_MODEL)

  def test_requests_run_concurrently_and_preserve_order(self):
    lock = threading.Lock()
    state = {'in_flight': 0, 'max_in_flight': 0}
    completion_order = []
    prompts = [f'p{i}' for i in range(4)]

    def slow_generate(**kwargs):
      prompt = kwargs['contents']
      with lock:
        state['in_flight'] += 1
        state['max_in_flight'] = max(state['max_in_flight'], state['in_flight'])
      # Earlier prompts sleep longer so they finish last.
      time.sleep(0.05 * (len(prompts) - prompts.index(prompt)))
      with lock:
        state['in_flight'] -= 1
        completion_order.append(prompt)
      return _make_response(f'answer for: {prompt}')

    client = _make_mock_client()
    client.models.generate_content.side_effect = slow_generate
    results = generate_from_string(_TEST_MODEL, prompts, client, {})

    self.assertGreater(state['max_in_flight'], 1)
    self.assertNotEqual(completion_order, prompts)
    self.assertEqual([r.text for r in results],
                     [f'answer for: {p}' for p in prompts])

  def test_concurrency_is_capped(self):
    lock = threading.Lock()
    state = {'in_flight': 0, 'max_in_flight': 0}

    def slow_generate(**kwargs):
      with lock:
        state['in_flight'] += 1
        state['max_in_flight'] = max(state['max_in_flight'], state['in_flight'])
      time.sleep(0.02)
      with lock:
        state['in_flight'] -= 1
      return _make_response('ok')

    client = _make_mock_client()
    client.models.generate_content.side_effect = slow_generate
    with mock.patch('apache_beam.ml.inference.gemini_inference.'
                    '_MAX_CONCURRENT_REQUESTS_PER_BATCH',
                    2):
      results = generate_from_string(
          _TEST_MODEL, [f'p{i}' for i in range(6)], client, {})

    self.assertEqual(len(results), 6)
    self.assertLessEqual(state['max_in_flight'], 2)

  @unittest.skipIf(errors is None, _GEMINI_NOT_INSTALLED)
  def test_propagates_request_error(self):
    def fail_on_second_prompt(**kwargs):
      if kwargs['contents'] == 'p1':
        raise errors.APIError(code=429, response_json={})
      return _make_response('ok')

    client = _make_mock_client()
    client.models.generate_content.side_effect = fail_on_second_prompt
    with self.assertRaises(errors.APIError):
      generate_from_string(_TEST_MODEL, ['p0', 'p1', 'p2'], client, {})


class GenerateImageFromStringsAndImagesTest(unittest.TestCase):
  def test_sends_each_element_as_its_own_request(self):
    client = _make_mock_client()
    client.models.generate_content.side_effect = _echo_contents
    elements = [['make it blue', 'context a'], ['make it red', 'context b']]
    results = generate_image_from_strings_and_images(
        _TEST_MODEL, elements, client, {})
    self.assertEqual([r.text for r in results],
                     [f'answer for: {e}' for e in elements])
    calls = client.models.generate_content.call_args_list
    self.assertCountEqual([c.kwargs['contents'] for c in calls], elements)


class GeminiModelHandlerRequestTest(unittest.TestCase):
  def _handler(self, request_fn):
    return GeminiModelHandler(
        model_name=_TEST_MODEL, request_fn=request_fn, api_key='123456789')

  def test_returns_one_result_per_input(self):
    client = _make_mock_client()
    client.models.generate_content.side_effect = _echo_contents
    prompts = ['p0', 'p1', 'p2']
    results = list(self._handler(generate_from_string).request(prompts, client))
    self.assertEqual([(r.example, r.inference.text) for r in results],
                     [(p, f'answer for: {p}') for p in prompts])
    self.assertEqual([r.model_id for r in results], [_TEST_MODEL] * 3)

  def test_accepts_single_response_for_single_input(self):
    def request_fn(model_name, batch, model, inference_args):
      return _make_response('only answer')

    results = list(self._handler(request_fn).request(['p0'], None))
    self.assertEqual([r.inference.text for r in results], ['only answer'])

  def test_rejects_single_response_for_multiple_inputs(self):
    def request_fn(model_name, batch, model, inference_args):
      return _make_response('one merged answer')

    with self.assertRaisesRegex(ValueError, 'one response per input'):
      self._handler(request_fn).request(['p0', 'p1', 'p2'], None)

  def test_rejects_wrong_number_of_responses(self):
    def request_fn(model_name, batch, model, inference_args):
      return [_make_response('a'), _make_response('b')]

    with self.assertRaisesRegex(ValueError, 'one response per input'):
      self._handler(request_fn).request(['p0', 'p1', 'p2'], None)


@unittest.skipIf(errors is None, _GEMINI_NOT_INSTALLED)
class GeminiModelHandlerPipelineTest(unittest.TestCase):
  def test_every_input_gets_its_own_result(self):
    handler = GeminiModelHandler(
        model_name=_TEST_MODEL,
        request_fn=_fake_request_fn,
        api_key='123456789',
        min_batch_size=5,
        max_batch_size=5)
    prompts = [f'prompt {i}' for i in range(20)]

    with TestPipeline() as p:
      results = (
          p
          | beam.Create(prompts)
          | RunInference(handler)
          | beam.Map(lambda r: (r.example, r.inference.text)))
      assert_that(results, equal_to([(x, f'answer for: {x}') for x in prompts]))

  def test_pipeline_sets_env_vars(self):
    handler = GeminiModelHandler(
        model_name=_TEST_MODEL,
        request_fn=_env_var_request_fn,
        api_key='123456789',
        env_vars={'FOO': 'bar'},
        num_retries=2)
    self.assertEqual(handler.num_retries, 2)

    with mock.patch.dict(os.environ):
      os.environ.pop('FOO', None)
      with TestPipeline() as p:
        results = (
            p
            | beam.Create(['What is Beam?'])
            | RunInference(handler)
            | beam.Map(lambda r: r.inference))
        assert_that(results, equal_to(['bar']))


if __name__ == '__main__':
  unittest.main()
