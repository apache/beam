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
import importlib.util
import os
import sys
import threading
import time
import types
import unittest
import zlib
from dataclasses import dataclass
from typing import Any
from unittest import mock

from parameterized import parameterized

import apache_beam as beam
from apache_beam.internal import pickler
from apache_beam.metrics.metric import MetricsFilter
from apache_beam.ml.inference import openai_inference
from apache_beam.ml.inference.base import PredictionResult
from apache_beam.ml.inference.base import RunInference
from apache_beam.ml.inference.openai_inference import OpenAIModelHandler
from apache_beam.ml.inference.openai_inference import _retry_on_appropriate_error
from apache_beam.ml.inference.openai_inference import chat_completion_from_conversation
from apache_beam.ml.inference.openai_inference import chat_completion_from_string
from apache_beam.ml.inference.openai_inference import embedding_from_string
from apache_beam.testing import test_utils
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that
from apache_beam.testing.util import equal_to
from apache_beam.utils.secret import GcpSecret
from apache_beam.utils.secret import Secret

# pylint: disable=ungrouped-imports
try:
  import httpx
  from openai import APIConnectionError
  from openai import APIStatusError
  from openai import APITimeoutError
except ImportError:
  # Only tests that use openai (types) directly are skipped. openai is not
  # needed for constructing pipelines, or for tests that use a fake openai
  # module.
  APIStatusError = None

_OPENAI_NOT_INSTALLED = 'OpenAI dependencies are not installed'

_TEST_MODEL = 'gpt-4o-mini'
_TEST_EMBEDDING_MODEL = 'text-embedding-3-small'
_TEST_SECRET_VERSION = 'projects/my-project/secrets/openai-key/versions/1'


@dataclass
class FakeChatMessage:
  content: str
  role: str = 'assistant'


@dataclass
class FakeChoice:
  message: FakeChatMessage
  finish_reason: str = 'stop'
  index: int = 0


@dataclass
class FakeChatCompletion:
  """Picklable stand-in for ChatCompletion."""
  choices: list
  model: str = _TEST_MODEL
  id: str = 'fake-id'
  usage: Any = None


@dataclass
class FakeEmbedding:
  """Picklable stand-in for Embedding."""
  embedding: list
  index: int
  object: str = 'embedding'


@dataclass
class FakeEmbeddingResponse:
  """Picklable stand-in for CreateEmbeddingResponse."""
  data: list
  model: str = _TEST_EMBEDDING_MODEL
  usage: Any = None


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
  """Returns obj pickled by pickler.dumps(), but not compressed.

  pickler.dumps() compresses the pickled bytes, so the result has to be
  decompressed to check whether it contains a given value.
  """
  return zlib.decompress(base64.b64decode(pickler.dumps(obj, use_zlib=True)))


@contextlib.contextmanager
def _fake_openai_module():
  """Replaces the openai module with a fake one, whose OpenAI is a mock."""
  fake_module = types.ModuleType('openai')
  fake_module.OpenAI = mock.MagicMock(name='OpenAI')
  # Also hides the real openai modules, if already imported, and restores them
  # afterwards.
  with test_utils.block_imports('openai'):
    sys.modules['openai'] = fake_module
    try:
      yield fake_module
    finally:
      del sys.modules['openai']


def _make_fake_chat_response(text):
  return FakeChatCompletion(
      choices=[FakeChoice(message=FakeChatMessage(content=text))])


def _make_fake_usage(prompt_tokens, completion_tokens, total_tokens):
  return types.SimpleNamespace(
      prompt_tokens=prompt_tokens,
      completion_tokens=completion_tokens,
      total_tokens=total_tokens)


def _make_fake_embedding_response(batch, embedding_dim=4):
  data = [
      FakeEmbedding(embedding=[0.1 * (i + 1)] * embedding_dim, index=i)
      for i in range(len(batch))
  ]
  return FakeEmbeddingResponse(data=data)


def _make_mock_http_response(status_code: int) -> 'httpx.Response':
  req = httpx.Request('POST', 'https://api.openai.com/v1/chat/completions')
  return httpx.Response(status_code=status_code, request=req)


def _make_mock_client() -> mock.MagicMock:
  client = mock.MagicMock()
  client.chat.completions.create = mock.MagicMock()
  client.embeddings.create = mock.MagicMock()
  return client


def _echo_last_message(**kwargs):
  """Returns a fake chat response derived from the request's last message.

  Chat requests within a batch are issued concurrently, so call order is
  nondeterministic; keying the response on the request contents lets tests
  check that results are returned in batch order.
  """
  return _make_fake_chat_response(
      f"answer for: {kwargs['messages'][-1]['content']}")


@unittest.skipIf(APIStatusError is None, _OPENAI_NOT_INSTALLED)
class RetryOnErrorTest(unittest.TestCase):
  def test_retry_on_rate_limit(self):
    e = APIStatusError(
        message="Rate limited",
        response=_make_mock_http_response(429),
        body=None)
    self.assertTrue(_retry_on_appropriate_error(e))

  def test_retry_on_server_error(self):
    e = APIStatusError(
        message="Internal server error",
        response=_make_mock_http_response(500),
        body=None)
    self.assertTrue(_retry_on_appropriate_error(e))

  def test_retry_on_503(self):
    e = APIStatusError(
        message="Service unavailable",
        response=_make_mock_http_response(503),
        body=None)
    self.assertTrue(_retry_on_appropriate_error(e))

  def test_retry_on_connection_error(self):
    req = httpx.Request('POST', 'https://api.openai.com/v1/chat/completions')
    e = APIConnectionError(request=req)
    self.assertTrue(_retry_on_appropriate_error(e))

  def test_retry_on_timeout_error(self):
    req = httpx.Request('POST', 'https://api.openai.com/v1/chat/completions')
    e = APITimeoutError(request=req)
    self.assertTrue(_retry_on_appropriate_error(e))

  def test_no_retry_on_400(self):
    e = APIStatusError(
        message="Bad request",
        response=_make_mock_http_response(400),
        body=None)
    self.assertFalse(_retry_on_appropriate_error(e))

  def test_no_retry_on_401(self):
    e = APIStatusError(
        message="Unauthorized",
        response=_make_mock_http_response(401),
        body=None)
    self.assertFalse(_retry_on_appropriate_error(e))

  def test_no_retry_on_403(self):
    e = APIStatusError(
        message="Forbidden", response=_make_mock_http_response(403), body=None)
    self.assertFalse(_retry_on_appropriate_error(e))

  def test_no_retry_on_non_api_error(self):
    self.assertFalse(_retry_on_appropriate_error(ValueError("oops")))
    self.assertFalse(_retry_on_appropriate_error(RuntimeError("fail")))


class ChatCompletionFromStringTest(unittest.TestCase):
  def test_sends_each_prompt(self):
    client = _make_mock_client()
    client.chat.completions.create.side_effect = _echo_last_message
    results = chat_completion_from_string(
        _TEST_MODEL, ['hello', 'world'], client, {})
    self.assertEqual(len(results), 2)
    self.assertEqual(results[0].choices[0].message.content, "answer for: hello")
    self.assertEqual(results[1].choices[0].message.content, "answer for: world")
    self.assertEqual(client.chat.completions.create.call_count, 2)

    calls = client.chat.completions.create.call_args_list
    sent_messages = sorted((c.kwargs['messages'] for c in calls),
                           key=lambda m: m[0]['content'])
    self.assertEqual(
        sent_messages,
        [[{
            "role": "user", "content": "hello"
        }], [{
            "role": "user", "content": "world"
        }]])
    for c in calls:
      self.assertEqual(c.kwargs['model'], _TEST_MODEL)

  def test_requests_run_concurrently_and_preserve_order(self):
    lock = threading.Lock()
    state = {'in_flight': 0, 'max_in_flight': 0}
    completion_order = []
    prompts = [f'p{i}' for i in range(4)]

    def slow_create(**kwargs):
      prompt = kwargs['messages'][-1]['content']
      with lock:
        state['in_flight'] += 1
        state['max_in_flight'] = max(state['max_in_flight'], state['in_flight'])
      # Earlier prompts sleep longer so they finish last.
      time.sleep(0.05 * (len(prompts) - prompts.index(prompt)))
      with lock:
        state['in_flight'] -= 1
        completion_order.append(prompt)
      return _make_fake_chat_response(f"answer for: {prompt}")

    client = _make_mock_client()
    client.chat.completions.create.side_effect = slow_create
    results = chat_completion_from_string(_TEST_MODEL, prompts, client, {})

    self.assertGreater(state['max_in_flight'], 1)
    self.assertNotEqual(completion_order, prompts)
    self.assertEqual([r.choices[0].message.content for r in results],
                     [f"answer for: {p}" for p in prompts])

  def test_concurrency_is_capped(self):
    lock = threading.Lock()
    state = {'in_flight': 0, 'max_in_flight': 0}

    def slow_create(**kwargs):
      with lock:
        state['in_flight'] += 1
        state['max_in_flight'] = max(state['max_in_flight'], state['in_flight'])
      time.sleep(0.02)
      with lock:
        state['in_flight'] -= 1
      return _make_fake_chat_response("ok")

    client = _make_mock_client()
    client.chat.completions.create.side_effect = slow_create
    with mock.patch('apache_beam.ml.inference.utils.'
                    '_MAX_CONCURRENT_REQUESTS_PER_BATCH',
                    2):
      results = chat_completion_from_string(
          _TEST_MODEL, [f'p{i}' for i in range(6)], client, {})

    self.assertEqual(len(results), 6)
    self.assertLessEqual(state['max_in_flight'], 2)

  @unittest.skipIf(APIStatusError is None, _OPENAI_NOT_INSTALLED)
  def test_propagates_request_error(self):
    rate_limited = APIStatusError(
        message="Rate limited",
        response=_make_mock_http_response(429),
        body=None)

    def create(**kwargs):
      if kwargs['messages'][-1]['content'] == 'bad':
        raise rate_limited
      return _make_fake_chat_response("ok")

    client = _make_mock_client()
    client.chat.completions.create.side_effect = create
    with self.assertRaises(APIStatusError) as ctx:
      chat_completion_from_string(
          _TEST_MODEL, ['good', 'bad', 'good'], client, {})
    self.assertIs(ctx.exception, rate_limited)
    self.assertTrue(_retry_on_appropriate_error(ctx.exception))

  def test_passes_inference_args(self):
    client = _make_mock_client()
    client.chat.completions.create.return_value = _make_fake_chat_response("ok")
    chat_completion_from_string(
        _TEST_MODEL, ['test'], client, {
            'max_tokens': 2048, 'temperature': 0.5
        })
    call_args = client.chat.completions.create.call_args
    self.assertEqual(call_args.kwargs['max_tokens'], 2048)
    self.assertEqual(call_args.kwargs['temperature'], 0.5)

  def test_prepends_system_prompt(self):
    client = _make_mock_client()
    client.chat.completions.create.return_value = _make_fake_chat_response("ok")
    chat_completion_from_string(
        _TEST_MODEL, ['test'], client, {'system': 'You are helpful.'})
    call_args = client.chat.completions.create.call_args
    self.assertEqual(
        call_args.kwargs['messages'],
        [
            {
                "role": "system", "content": "You are helpful."
            },
            {
                "role": "user", "content": "test"
            },
        ])
    self.assertNotIn('system', call_args.kwargs)


class ChatCompletionFromConversationTest(unittest.TestCase):
  def test_sends_conversation(self):
    client = _make_mock_client()
    client.chat.completions.create.return_value = (
        _make_fake_chat_response("Paris!"))
    convo = [
        {
            "role": "user", "content": "What is the capital of France?"
        },
    ]
    results = chat_completion_from_conversation(
        _TEST_MODEL, [convo], client, {})
    self.assertEqual(len(results), 1)
    call_args = client.chat.completions.create.call_args
    self.assertEqual(call_args.kwargs['messages'], convo)

  def test_prepends_system_prompt_to_conversation(self):
    client = _make_mock_client()
    client.chat.completions.create.return_value = _make_fake_chat_response("ok")
    convo = [
        {
            "role": "user", "content": "Hello"
        },
    ]
    chat_completion_from_conversation(
        _TEST_MODEL, [convo], client, {'system': 'Be concise.'})
    call_args = client.chat.completions.create.call_args
    self.assertEqual(
        call_args.kwargs['messages'],
        [
            {
                "role": "system", "content": "Be concise."
            },
            {
                "role": "user", "content": "Hello"
            },
        ])
    self.assertNotIn('system', call_args.kwargs)


class EmbeddingFromStringTest(unittest.TestCase):
  def test_sends_batch_to_embeddings(self):
    client = _make_mock_client()
    fake_resp = _make_fake_embedding_response(['hello', 'world'])
    client.embeddings.create.return_value = fake_resp

    results = embedding_from_string(
        _TEST_EMBEDDING_MODEL, ['hello', 'world'], client, {})
    self.assertEqual(len(results), 2)
    client.embeddings.create.assert_called_once_with(
        model=_TEST_EMBEDDING_MODEL, input=['hello', 'world'])

  def test_preserves_order_via_index(self):
    client = _make_mock_client()
    # Out of order data
    fake_resp = FakeEmbeddingResponse(
        data=[
            FakeEmbedding(embedding=[0.2], index=1),
            FakeEmbedding(embedding=[0.1], index=0),
        ])
    client.embeddings.create.return_value = fake_resp

    results = embedding_from_string(
        _TEST_EMBEDDING_MODEL, ['first', 'second'], client, {})
    self.assertEqual(results[0].index, 0)
    self.assertEqual(results[0].embedding, [0.1])
    self.assertEqual(results[1].index, 1)
    self.assertEqual(results[1].embedding, [0.2])

  def test_passes_inference_args(self):
    client = _make_mock_client()
    client.embeddings.create.return_value = _make_fake_embedding_response(['a'])
    embedding_from_string(
        _TEST_EMBEDDING_MODEL, ['a'], client, {'dimensions': 256})
    call_args = client.embeddings.create.call_args
    self.assertEqual(call_args.kwargs['dimensions'], 256)


class GetTokensTest(unittest.TestCase):
  @parameterized.expand([
      ('chat', (10, 2, 12), (10, 2)),
      ('embeddings', (10, None, 10), (10, 0)),
      ('no_total', (10, 2, None), (10, 2)),
      # For example, Gemini's OpenAI-compatible endpoint.
      ('reasoning_tokens_only_in_total', (10, 2, 62), (10, 52)),
      ('no_input', (None, 2, 62), (0, 2)),
      ('only_total', (None, None, 62), (0, 0)),
      ('invalid', ('10', -2, 62.0), (0, 0)),
  ])
  def test_get_tokens(self, unused_name, usage, expected):
    response = _make_fake_chat_response('ok')
    response.usage = _make_fake_usage(*usage)
    self.assertEqual(openai_inference._get_tokens(response), expected)

  def test_no_usage(self):
    response = _make_fake_chat_response('ok')
    self.assertEqual(openai_inference._get_tokens(response), (0, 0))


class OpenAIModelHandlerTest(unittest.TestCase):
  def test_max_batch_weight_requires_element_size_fn(self):
    with self.assertRaisesRegex(ValueError,
                                "max_batch_weight requires element_size_fn"):
      OpenAIModelHandler(
          model_name=_TEST_MODEL,
          request_fn=chat_completion_from_string,
          max_batch_weight=100)

  def test_max_batch_weight_cannot_combine_with_length_batching(self):
    with self.assertRaisesRegex(
        ValueError, "cannot be combined with length-based batching"):
      OpenAIModelHandler(
          model_name=_TEST_MODEL,
          request_fn=chat_completion_from_string,
          max_batch_weight=100,
          element_size_fn=len,
          batch_length_fn=len)

  def test_batch_bucket_boundaries_require_batch_length_fn(self):
    with self.assertRaisesRegex(
        ValueError, "batch_bucket_boundaries requires batch_length_fn"):
      OpenAIModelHandler(
          model_name=_TEST_MODEL,
          request_fn=chat_completion_from_string,
          batch_bucket_boundaries=[16, 32])

  def test_create_client_with_api_key(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='test-key-123')
    with _fake_openai_module() as fake_openai:
      handler.create_client()
    fake_openai.OpenAI.assert_called_once_with(
        api_key='test-key-123', max_retries=0)

  def test_create_client_from_env(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL, request_fn=chat_completion_from_string)
    with _fake_openai_module() as fake_openai:
      handler.create_client()
    fake_openai.OpenAI.assert_called_once_with(max_retries=0)

  def test_create_client_with_all_options(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='test-key-123',
        organization='test-org',
        project='test-proj',
        base_url='https://custom.endpoint.com/v1',
        client_args={'timeout': 30.0})
    with _fake_openai_module() as fake_openai:
      handler.create_client()
    fake_openai.OpenAI.assert_called_once_with(
        api_key='test-key-123',
        organization='test-org',
        project='test-proj',
        base_url='https://custom.endpoint.com/v1',
        max_retries=0,
        timeout=30.0)

  def test_request_returns_prediction_results(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='fake')
    mock_client = _make_mock_client()
    responses = {
        'q1': _make_fake_chat_response("answer 1"),
        'q2': _make_fake_chat_response("answer 2"),
    }
    mock_client.chat.completions.create.side_effect = (
        lambda **kwargs: responses[kwargs['messages'][-1]['content']])

    results = list(handler.request(['q1', 'q2'], mock_client, {}))

    self.assertEqual(len(results), 2)
    self.assertIsInstance(results[0], PredictionResult)
    self.assertEqual(results[0].example, 'q1')
    self.assertEqual(results[0].inference, responses['q1'])
    self.assertEqual(results[0].model_id, _TEST_MODEL)
    self.assertEqual(results[1].example, 'q2')
    self.assertEqual(results[1].inference, responses['q2'])

  def test_batch_elements_kwargs(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='fake',
        min_batch_size=2,
        max_batch_size=10,
        max_batch_duration_secs=5,
        max_batch_weight=100,
        element_size_fn=len)
    kwargs = handler.batch_elements_kwargs()
    self.assertEqual(kwargs['min_batch_size'], 2)
    self.assertEqual(kwargs['max_batch_size'], 10)
    self.assertEqual(kwargs['max_batch_duration_secs'], 5)
    self.assertEqual(kwargs['max_batch_weight'], 100)

  def test_default_max_batch_size(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='fake')
    self.assertEqual(handler.batch_elements_kwargs(), {'max_batch_size': 32})

  def test_default_max_batch_size_for_embeddings(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_EMBEDDING_MODEL,
        request_fn=embedding_from_string,
        api_key='fake')
    self.assertEqual(handler.batch_elements_kwargs(), {'max_batch_size': 2048})

  def test_default_max_batch_size_is_not_below_min_batch_size(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='fake',
        min_batch_size=64)
    self.assertEqual(
        handler.batch_elements_kwargs(), {
            'min_batch_size': 64, 'max_batch_size': 64
        })

  def test_no_default_max_batch_size_when_size_is_element_size_fn(self):
    # Without max_batch_weight, max_batch_size is counted in element_size_fn
    # units, so a default of 32 or 2048 would mean that many characters here.
    for request_fn in (chat_completion_from_string, embedding_from_string):
      handler = OpenAIModelHandler(
          model_name=_TEST_MODEL,
          request_fn=request_fn,
          api_key='fake',
          element_size_fn=len)
      self.assertEqual(
          handler.batch_elements_kwargs(), {'element_size_fn': len})

  def test_default_max_batch_size_with_max_batch_weight(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_EMBEDDING_MODEL,
        request_fn=embedding_from_string,
        api_key='fake',
        element_size_fn=len,
        max_batch_weight=1000)
    self.assertEqual(
        handler.batch_elements_kwargs(),
        {
            'max_batch_size': 2048,
            'max_batch_weight': 1000,
            'element_size_fn': len
        })

  def test_no_default_max_batch_size_with_custom_request_fn(self):
    # A custom request_fn may send the whole batch in one request.
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=_fake_chat_request_fn,
        api_key='fake')
    self.assertEqual(handler.batch_elements_kwargs(), {})

  def test_custom_retry_filter(self):
    custom_filter = lambda e: False
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        retry_filter=custom_filter)
    self.assertEqual(handler.retry_filter, custom_filter)


class SystemPromptTest(unittest.TestCase):
  def test_system_prompt_passed_via_inference_args(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='fake')
    mock_client = _make_mock_client()
    mock_client.chat.completions.create.return_value = (
        _make_fake_chat_response("ok"))

    handler.request(['test'], mock_client, {'system': 'Be concise.'})

    call_args = mock_client.chat.completions.create.call_args
    self.assertEqual(
        call_args.kwargs['messages'][0], {
            "role": "system", "content": "Be concise."
        })
    self.assertNotIn('system', call_args.kwargs)

  def test_no_system_prompt_when_omitted(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='fake')
    mock_client = _make_mock_client()
    mock_client.chat.completions.create.return_value = (
        _make_fake_chat_response("ok"))

    handler.request(['test'], mock_client, {})

    call_args = mock_client.chat.completions.create.call_args
    self.assertEqual(
        call_args.kwargs['messages'], [{
            "role": "user", "content": "test"
        }])


class ResponseFormatTest(unittest.TestCase):
  _SCHEMA = {
      'type': 'json_schema',
      'json_schema': {
          'name': 'answer_schema',
          'schema': {
              'type': 'object',
              'properties': {
                  'answer': {
                      'type': 'string'
                  }
              },
              'required': ['answer'],
              'additionalProperties': False,
          },
          'strict': True,
      },
  }

  def test_response_format_passed_via_inference_args(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='fake')
    mock_client = _make_mock_client()
    mock_client.chat.completions.create.return_value = (
        _make_fake_chat_response('{"answer":"ok"}'))

    handler.request(['test'], mock_client, {'response_format': self._SCHEMA})

    call_args = mock_client.chat.completions.create.call_args
    self.assertEqual(call_args.kwargs['response_format'], self._SCHEMA)

  def test_no_response_format_when_omitted(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='fake')
    mock_client = _make_mock_client()
    mock_client.chat.completions.create.return_value = (
        _make_fake_chat_response("ok"))

    handler.request(['test'], mock_client, {})

    call_args = mock_client.chat.completions.create.call_args
    self.assertNotIn('response_format', call_args.kwargs)


def _fake_chat_request_fn(model_name, batch, client, inference_args):
  """A picklable request function that returns fake chat responses."""
  return [
      FakeChatCompletion(
          choices=[
              FakeChoice(message=FakeChatMessage(content=f'answer for: {p}'))
          ]) for p in batch
  ]


def _fake_embedding_request_fn(model_name, batch, client, inference_args):
  """A picklable request function that returns fake embedding responses."""
  return [
      FakeEmbedding(embedding=[0.1, 0.2], index=i) for i, _ in enumerate(batch)
  ]


def _env_var_request_fn(model_name, batch, client, inference_args):
  """A picklable request function that returns the value of FOO."""
  return [os.environ.get('FOO') for _ in batch]


class _OpenAIModelHandlerWithUsage(OpenAIModelHandler):
  """Uses a fake client whose responses report token usage.

  The first request for the prompt 'fails once' fails, but only after all three
  requests of its batch were sent.
  """
  def create_client(self):
    batch_is_sent = threading.Barrier(3, timeout=30)
    errors = [ConnectionError()]

    def create_chat_completion(model, messages):
      batch_is_sent.wait()
      prompt = messages[-1]['content']
      if prompt == 'fails once' and errors:
        raise errors.pop()
      tokens = {'a': 1, 'fails once': 10, 'b': 100}[prompt]
      response = _make_fake_chat_response(prompt)
      response.usage = _make_fake_usage(tokens, 2 * tokens, 3 * tokens)
      return response

    def create_embeddings(model, input):
      response = _make_fake_embedding_response(input)
      response.usage = _make_fake_usage(10, None, 10)
      return response

    client = _make_mock_client()
    client.chat.completions.create.side_effect = create_chat_completion
    client.embeddings.create.side_effect = create_embeddings
    return client


@unittest.skipIf(APIStatusError is None, _OPENAI_NOT_INSTALLED)
class OpenAIRunInferencePipelineTest(unittest.TestCase):
  def test_pipeline_sets_env_vars(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=_env_var_request_fn,
        api_key='fake-key',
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

  def test_pipeline_chat_e2e(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=_fake_chat_request_fn,
        api_key='fake-key',
        max_batch_size=5,
    )

    prompts = ['What is Beam?', 'What is MapReduce?']

    with TestPipeline() as p:
      results = (
          p
          | beam.Create(prompts)
          | RunInference(handler)
          | beam.Map(lambda r: r.example))
      assert_that(results, equal_to(prompts))

  def test_pipeline_with_system_prompt(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=_fake_chat_request_fn,
        api_key='fake-key',
        max_batch_size=5,
    )

    prompts = ['Tell me about Beam.']

    with TestPipeline() as p:
      results = (
          p
          | beam.Create(prompts)
          | RunInference(
              handler, inference_args={'system': 'You respond in haiku form.'})
          | beam.Map(lambda r: r.example))
      assert_that(results, equal_to(prompts))

  def test_pipeline_embeddings_e2e(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_EMBEDDING_MODEL,
        request_fn=_fake_embedding_request_fn,
        api_key='fake-key',
        max_batch_size=5,
    )

    inputs = ['text one', 'text two']

    with TestPipeline() as p:
      results = (
          p
          | beam.Create(inputs)
          | RunInference(handler)
          | beam.Map(lambda r: r.example))
      assert_that(results, equal_to(inputs))


class OpenAITokenMetricsTest(unittest.TestCase):
  """These tests don't require openai to be installed."""
  def _run_and_get_counters(self, request_fn, batch, expected_answers=None):
    handler = _OpenAIModelHandlerWithUsage(
        model_name=_TEST_MODEL,
        request_fn=request_fn,
        api_key='fake-key',
        retry_filter=lambda error: isinstance(error, ConnectionError))
    pipeline = TestPipeline()
    results = pipeline | beam.Create([batch]) | RunInference(
        handler.with_no_batching())
    if expected_answers:
      answers = results | beam.Map(
          lambda r: r.inference.choices[0].message.content)
      assert_that(answers, equal_to(expected_answers))
    result = pipeline.run()
    result.wait_until_finish()
    counters = result.metrics().query(
        MetricsFilter().with_namespace('OpenAIModelHandler'))['counters']
    return {c.key.metric.name: c.committed for c in counters}

  @parameterized.expand([
      ('string', chat_completion_from_string, ['a', 'fails once', 'b']),
      (
          'conversation',
          chat_completion_from_conversation,
          [[{
              'role': 'user', 'content': prompt
          }] for prompt in ('a', 'fails once', 'b')]),
  ])
  @mock.patch('apache_beam.ml.inference.base.ReactiveThrottler.throttle')
  @mock.patch('apache_beam.ml.inference.base.retry.Clock.sleep')
  def test_counts_tokens_of_every_response(
      self, unused_name, request_fn, batch, unused_sleep, unused_throttle):
    # Two responses from the first try, which were dropped, and three from the
    # second.
    counters = self._run_and_get_counters(
        request_fn, batch, expected_answers=['a', 'fails once', 'b'])
    self.assertEqual(
        counters, {
            'num_input_tokens': 101 + 111, 'num_output_tokens': 202 + 222
        })

  def test_counts_embedding_tokens(self):
    self.assertEqual(
        self._run_and_get_counters(embedding_from_string, ['a', 'b', 'c']),
        {'num_input_tokens': 10})


class ApiKeySecretTest(unittest.TestCase):
  """Tests for reading the API key from a secret when creating the client."""
  def test_create_client_reads_api_key_from_secret(self):
    secret = _FakeSecret(b'sk-from-secret\n')
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key_secret=secret)
    # The secret is only read when the client is created, i.e. on the workers.
    self.assertEqual(secret.reads, 0)
    with _fake_openai_module() as fake_openai:
      handler.create_client()
    # The trailing newline, which secret values often have, is removed.
    fake_openai.OpenAI.assert_called_once_with(
        api_key='sk-from-secret', max_retries=0)
    self.assertEqual(secret.reads, 1)

  def test_create_client_reads_api_key_from_secret_manager(self):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key_secret=_TEST_SECRET_VERSION,
        base_url='https://custom.endpoint.com/v1')
    with mock.patch.object(
        GcpSecret,
        'get_secret_bytes',
        autospec=True,
        return_value=b'sk-from-secret-manager') as get_secret_bytes:
      with _fake_openai_module() as fake_openai:
        handler.create_client()
    get_secret_bytes.assert_called_once_with(GcpSecret(_TEST_SECRET_VERSION))
    fake_openai.OpenAI.assert_called_once_with(
        api_key='sk-from-secret-manager',
        base_url='https://custom.endpoint.com/v1',
        max_retries=0)

  @parameterized.expand([
      ('secret_version', _TEST_SECRET_VERSION, _TEST_SECRET_VERSION),
      (
          'secret_without_version',
          'projects/my-project/secrets/openai-key',
          'projects/my-project/secrets/openai-key/versions/latest'),
      (
          'beam_secret_string',
          f'type:GcpSecret;version_name:{_TEST_SECRET_VERSION}',
          _TEST_SECRET_VERSION),
      ('secret_object', GcpSecret(_TEST_SECRET_VERSION), _TEST_SECRET_VERSION),
  ])
  def test_api_key_secret(self, unused_name, api_key_secret, version_name):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key_secret=api_key_secret)
    self.assertEqual(handler.api_key_secret, GcpSecret(version_name))

  def test_api_key_and_api_key_secret_cannot_both_be_set(self):
    with self.assertRaisesRegex(ValueError,
                                'Only one of api_key and api_key_secret'):
      OpenAIModelHandler(
          model_name=_TEST_MODEL,
          request_fn=chat_completion_from_string,
          api_key='sk-key',
          api_key_secret=_TEST_SECRET_VERSION)

  def test_invalid_api_key_secret_is_not_included_in_error(self):
    # For example, if the API key itself is passed as the secret by mistake.
    with self.assertRaisesRegex(ValueError, 'Invalid api_key_secret') as ctx:
      OpenAIModelHandler(
          model_name=_TEST_MODEL,
          request_fn=chat_completion_from_string,
          api_key_secret='sk-proj-not-a-secret-name')
    self.assertNotIn('sk-proj-not-a-secret-name', str(ctx.exception))

  def test_api_key_secret_must_be_str_or_secret(self):
    with self.assertRaisesRegex(TypeError, 'api_key_secret must be a str'):
      OpenAIModelHandler(
          model_name=_TEST_MODEL,
          request_fn=chat_completion_from_string,
          api_key_secret=123)

  def test_serialized_handler_contains_api_key(self):
    # Checks that _uncompressed_pickle() can find the key, i.e. that
    # test_serialized_handler_does_not_contain_api_key would detect it.
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key='sk-very-secret')
    self.assertIn(b'sk-very-secret', _uncompressed_pickle(handler))

  def test_serialized_handler_does_not_contain_api_key(self):
    # Uses GcpSecret, which, unlike _FakeSecret, only stores a reference to the
    # secret (its version name) and not the secret value itself.
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key_secret=_TEST_SECRET_VERSION)
    with mock.patch.object(GcpSecret,
                           'get_secret_bytes',
                           return_value=b'sk-very-secret'):
      with _fake_openai_module() as fake_openai:
        handler.create_client()
    self.assertEqual(
        fake_openai.OpenAI.call_args.kwargs['api_key'], 'sk-very-secret')
    # Serializes the handler after creating the client, to also check that the
    # handler does not store the key that was read from the secret.
    serialized = _uncompressed_pickle(handler)
    self.assertIn(_TEST_SECRET_VERSION.encode(), serialized)
    self.assertNotIn(b'sk-very-secret', serialized)

  @parameterized.expand([
      ('empty', b''),
      ('whitespace_only', b' \n'),
  ])
  def test_create_client_fails_for_empty_api_key_secret(
      self, unused_name, secret_value):
    handler = OpenAIModelHandler(
        model_name=_TEST_MODEL,
        request_fn=chat_completion_from_string,
        api_key_secret=_FakeSecret(secret_value))
    with _fake_openai_module() as fake_openai:
      with self.assertRaisesRegex(ValueError,
                                  'API key read from api_key_secret is empty'):
        handler.create_client()
    fake_openai.OpenAI.assert_not_called()


class OpenAIJobSubmissionTest(unittest.TestCase):
  """Tests that openai, and the API key, are only used by the workers.

  openai should only be needed for sending requests when the pipeline is
  executed (for example, on the workers), but not for constructing and
  submitting the pipeline. Similarly, the API key secret should only be read by
  the workers. These tests don't require openai to be installed.
  """
  def test_importing_module_does_not_import_openai(self):
    # Executes the module in a new module object, i.e. without replacing the
    # already imported module.
    spec = importlib.util.find_spec(openai_inference.__name__)
    with test_utils.block_imports('openai') as attempted_imports:
      spec.loader.exec_module(importlib.util.module_from_spec(spec))
    self.assertEqual(attempted_imports, [])

  @parameterized.expand([
      ('chat_completion_from_string', chat_completion_from_string),
      ('chat_completion_from_conversation', chat_completion_from_conversation),
      ('embedding_from_string', embedding_from_string),
  ])
  def test_job_submission_does_not_use_openai_or_api_key_secret(
      self, unused_name, request_fn):
    with mock.patch.object(GcpSecret, 'get_secret_bytes') as get_secret_bytes:
      with test_utils.block_imports('openai') as attempted_imports:
        model_handler = OpenAIModelHandler(
            model_name=_TEST_MODEL,
            request_fn=request_fn,
            api_key_secret=_TEST_SECRET_VERSION)
        pipeline = beam.Pipeline()
        _ = (
            pipeline
            | beam.Create(['What is Apache Beam?'])
            | RunInference(model_handler))
        # Serializes the pipeline, as done during job submission, and
        # deserializes it again. Deserializing fails if the pipeline references
        # (i.e. requires) a module that can't be imported.
        beam.Pipeline.from_runner_api(
            pipeline.to_runner_api(), pipeline.runner, pipeline.options)
    self.assertEqual(attempted_imports, [])
    get_secret_bytes.assert_not_called()

  def test_creating_client_requires_openai(self):
    model_handler = OpenAIModelHandler(
        model_name=_TEST_MODEL, request_fn=chat_completion_from_string)
    with test_utils.block_imports('openai'):
      with self.assertRaisesRegex(ImportError, 'openai is required'):
        model_handler.create_client()

  def test_retry_filter_does_not_require_openai(self):
    with test_utils.block_imports('openai') as attempted_imports:
      self.assertFalse(_retry_on_appropriate_error(RuntimeError('error')))
    self.assertEqual(attempted_imports, ['openai'])


if __name__ == '__main__':
  unittest.main()
