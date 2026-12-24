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

"""End-to-end test for the streaming wordcount example."""

# pytype: skip-file

import logging
import unittest
import uuid

import pytest
from hamcrest.core.core.allof import all_of

from apache_beam.examples import streaming_wordcount
from apache_beam.io.gcp.tests.pubsub_matcher import PubSubMessageMatcher
from apache_beam.runners.runner import PipelineState
from apache_beam.testing import test_utils
from apache_beam.testing.pipeline_verifiers import PipelineStateMatcher
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.utils import retry

INPUT_TOPIC = 'wc_topic_input'
OUTPUT_TOPIC = 'wc_topic_output'
INPUT_SUB = 'wc_subscription_input'
OUTPUT_SUB = 'wc_subscription_output'

DEFAULT_INPUT_NUMBERS = 500
# The streaming job never finishes by itself, so the runner waits only this
# long before it runs the checks. The Pub/Sub check then pulls until all
# expected counts have arrived, or PUBSUB_TIMEOUT_SECS have passed, so the test
# ends as soon as the output is complete.
WAIT_UNTIL_FINISH_DURATION = 60 * 1000  # in milliseconds
PUBSUB_TIMEOUT_SECS = 10 * 60


class StreamingWordCountIT(unittest.TestCase):
  def setUp(self):
    self.test_pipeline = TestPipeline(is_integration_test=True)
    self.project = self.test_pipeline.get_option('project')
    self.uuid = str(uuid.uuid4())

    # Set up PubSub environment.
    from google.cloud import pubsub
    self.pub_client = pubsub.PublisherClient()
    self.sub_client = pubsub.SubscriberClient()

    gcp_retry = retry.with_exponential_backoff(
        num_retries=3,
        initial_delay_secs=2,
        retry_filter=retry.retry_on_server_errors_timeout_or_quota_issues_filter
    )

    self.input_topic = gcp_retry(self.pub_client.create_topic)(
        name=self.pub_client.topic_path(self.project, INPUT_TOPIC + self.uuid))
    self.output_topic = gcp_retry(self.pub_client.create_topic)(
        name=self.pub_client.topic_path(self.project, OUTPUT_TOPIC + self.uuid))

    self.input_sub = gcp_retry(self.sub_client.create_subscription)(
        name=self.sub_client.subscription_path(
            self.project, INPUT_SUB + self.uuid),
        topic=self.input_topic.name)
    self.output_sub = gcp_retry(self.sub_client.create_subscription)(
        name=self.sub_client.subscription_path(
            self.project, OUTPUT_SUB + self.uuid),
        topic=self.output_topic.name,
        ack_deadline_seconds=60)
    import time
    time.sleep(10)

  def _inject_numbers(self, topic, num_messages):
    """Inject numbers as test data to PubSub."""
    logging.debug('Injecting %d numbers to topic %s', num_messages, topic.name)
    futures = []
    for n in range(num_messages):
      futures.append(
          self.pub_client.publish(
              self.input_topic.name, str(n).encode('utf-8')))
    for future in futures:
      future.result()

  def tearDown(self):
    test_utils.cleanup_subscriptions(
        self.sub_client, [self.input_sub, self.output_sub])
    test_utils.cleanup_topics(
        self.pub_client, [self.input_topic, self.output_topic])

  @pytest.mark.it_postcommit
  def test_streaming_wordcount_it(self):
    # Build expected dataset.
    expected_msg = [('%d: 1' % num).encode('utf-8')
                    for num in range(DEFAULT_INPUT_NUMBERS)]

    # Set extra options to the pipeline for test purpose
    state_verifier = PipelineStateMatcher(PipelineState.RUNNING)
    pubsub_msg_verifier = PubSubMessageMatcher(
        self.project,
        self.output_sub.name,
        expected_msg,
        timeout=PUBSUB_TIMEOUT_SECS)
    extra_opts = {
        'input_subscription': self.input_sub.name,
        'output_topic': self.output_topic.name,
        'wait_until_finish_duration': WAIT_UNTIL_FINISH_DURATION,
        'on_success_matcher': all_of(state_verifier, pubsub_msg_verifier)
    }

    # Generate input data and inject to PubSub.
    self._inject_numbers(self.input_topic, DEFAULT_INPUT_NUMBERS)

    # Get pipeline options from command argument: --test-pipeline-options,
    # and start pipeline job by calling pipeline main function.
    streaming_wordcount.run(
        self.test_pipeline.get_full_options_as_args(**extra_opts),
        save_main_session=False)


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.DEBUG)
  unittest.main()
