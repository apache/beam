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

"""Unit tests for the windowing classes."""

# pytype: skip-file

import unittest

from apache_beam import coders
from apache_beam.runners import pipeline_context
from apache_beam.transforms import environments


class PipelineContextTest(unittest.TestCase):
  def test_deduplication(self):
    context = pipeline_context.PipelineContext()
    bytes_coder_ref = context.coders.get_id(coders.BytesCoder())
    bytes_coder_ref2 = context.coders.get_id(coders.BytesCoder())
    self.assertEqual(bytes_coder_ref, bytes_coder_ref2)

  def test_deduplication_by_proto(self):
    context = pipeline_context.PipelineContext()
    env_proto = environments.SubprocessSDKEnvironment(
        command_string="foo").to_runner_api(None)
    env_ref_1 = context.environments.get_by_proto(env_proto)
    env_ref_2 = context.environments.get_by_proto(env_proto, deduplicate=True)
    self.assertEqual(env_ref_1, env_ref_2)

  def test_equal_environments_are_deduplicated_when_fetched_by_obj_or_proto(
      self):
    context = pipeline_context.PipelineContext()

    env = environments.SubprocessSDKEnvironment(command_string="foo")
    env_proto = env.to_runner_api(None)
    id_from_proto = context.environments.get_by_proto(env_proto)
    id_from_obj = context.environments.get_id(env)
    self.assertEqual(id_from_obj, id_from_proto)
    self.assertEqual(
        context.environments.get_by_id(id_from_obj).command_string, "foo")

    env = environments.SubprocessSDKEnvironment(command_string="bar")
    env_proto = env.to_runner_api(None)
    id_from_obj = context.environments.get_id(env)
    id_from_proto = context.environments.get_by_proto(
        env_proto, deduplicate=True)
    self.assertEqual(id_from_obj, id_from_proto)
    self.assertEqual(
        context.environments.get_by_id(id_from_obj).command_string, "bar")

  def test_serialization(self):
    context = pipeline_context.PipelineContext()
    float_coder_ref = context.coders.get_id(coders.FloatCoder())
    bytes_coder_ref = context.coders.get_id(coders.BytesCoder())
    proto = context.to_runner_api()
    context2 = pipeline_context.PipelineContext.from_runner_api(proto)
    self.assertEqual(
        coders.FloatCoder(), context2.coders.get_by_id(float_coder_ref))
    self.assertEqual(
        coders.BytesCoder(), context2.coders.get_by_id(bytes_coder_ref))

  def test_add_coder_after_deserialization(self):
    context = pipeline_context.PipelineContext()
    original = coders.TupleCoder((coders.BytesCoder(), ))
    original_id = context.coders.get_id(original)
    components = context.to_runner_api()
    original_proto = components.coders[original_id].SerializeToString()

    restored = pipeline_context.PipelineContext.from_runner_api(components)
    added = coders.TupleCoder((coders.VarIntCoder(), ))
    added_id = restored.coders.get_id(added)
    self.assertNotEqual(original_id, added_id)
    self.assertEqual(added_id, restored.coders.get_id(added))

    updated = restored.to_runner_api()
    self.assertEqual(
        original_proto, updated.coders[original_id].SerializeToString())
    round_trip = pipeline_context.PipelineContext.from_runner_api(updated)
    self.assertEqual(original, round_trip.coders.get_by_id(original_id))
    self.assertEqual(added, round_trip.coders.get_by_id(added_id))

  def test_preserve_imported_environment(self):
    env = environments.SubprocessSDKEnvironment(command_string="foo")
    context = pipeline_context.PipelineContext(default_environment=env)
    env_id = context.default_environment_id()

    restored = pipeline_context.PipelineContext.from_runner_api(
        context.to_runner_api())
    self.assertEqual(env, restored.environments.get_by_id(env_id))
    self.assertNotEqual(env_id, restored.default_environment_id())

  def test_reuse_imported_default_environment(self):
    context = pipeline_context.PipelineContext()
    components = context.to_runner_api()
    restored = pipeline_context.PipelineContext.from_runner_api(components)
    self.assertEqual(
        context.default_environment_id(), restored.default_environment_id())
    self.assertEqual(components, restored.to_runner_api())

  def test_import_with_shared_id_map(self):
    context = pipeline_context.PipelineContext()
    coder = coders.BytesCoder()
    coder_id = context.coders.get_id(coder, label='shared')
    components = context.to_runner_api()
    restored = pipeline_context.PipelineContext(
        components, component_id_map=context.component_id_map)
    self.assertEqual(coder_id, restored.coders.get_id(coder))

    other = pipeline_context.PipelineContext()
    other_coder = coders.VarIntCoder()
    self.assertEqual(coder_id, other.coders.get_id(other_coder, label='shared'))
    conflicting = pipeline_context.PipelineContext(
        components, component_id_map=other.component_id_map)
    with self.assertRaisesRegex(ValueError, 'already taken'):
      conflicting.coders.get_id(other_coder)
    self.assertEqual(coder, conflicting.coders.get_by_id(coder_id))
    self.assertEqual(components, conflicting.to_runner_api())

  def test_common_id_assignment(self):
    context = pipeline_context.PipelineContext()
    float_coder_ref = context.coders.get_id(coders.FloatCoder())
    bytes_coder_ref = context.coders.get_id(coders.BytesCoder())
    context2 = pipeline_context.PipelineContext(
        component_id_map=context.component_id_map)

    bytes_coder_ref2 = context2.coders.get_id(coders.BytesCoder())
    float_coder_ref2 = context2.coders.get_id(coders.FloatCoder())

    self.assertEqual(bytes_coder_ref, bytes_coder_ref2)
    self.assertEqual(float_coder_ref, float_coder_ref2)


if __name__ == '__main__':
  unittest.main()
