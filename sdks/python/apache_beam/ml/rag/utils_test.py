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

import unittest
from collections import defaultdict

from apache_beam.ml.rag.types import Chunk
from apache_beam.ml.rag.types import Content
from apache_beam.ml.rag.types import Embedding
from apache_beam.ml.rag.utils import parse_chunk_strings


class ParseChunkStringsTest(unittest.TestCase):
  def test_parses_chunk_strings(self):
    # Regression guard: the format printed by the enrichment examples.
    chunk_str = (
        "Chunk(content=Content(text='doc'), id='q1', index=2, "
        "metadata={'tags': {'x'}, "
        "'enrichment_data': defaultdict(<class 'list'>, "
        "{'id': [1], 'distance': [-0.5], 'fields': [{'a': None}]})}, "
        "embedding=Embedding(dense_embedding=[0.1, -0.2], "
        "sparse_embedding=([1, 3], [0.5, -1.0])))")
    expected = Chunk(
        content=Content(text='doc'),
        id='q1',
        index=2,
        metadata={
            'tags': {'x'},
            'enrichment_data': defaultdict(
                list, {
                    'id': [1], 'distance': [-0.5], 'fields': [{
                        'a': None
                    }]
                })
        },
        embedding=Embedding(
            dense_embedding=[0.1, -0.2], sparse_embedding=([1, 3], [0.5,
                                                                    -1.0])))
    self.assertEqual(parse_chunk_strings([chunk_str]), [expected])

  def test_parses_chunk_repr(self):
    # repr() spells the class name EmbeddableItem.
    chunk = Chunk(
        content=Content(text='doc'),
        metadata={'k': defaultdict(list, {'a': [1]})},
        embedding=Embedding(dense_embedding=[-0.1]))
    self.assertEqual(parse_chunk_strings([repr(chunk)]), [chunk])

  def test_rejects_non_chunk_value(self):
    # Regression guard.
    with self.assertRaisesRegex(ValueError, 'not a Chunk instance'):
      parse_chunk_strings(["Content(text='x')"])

  def test_rejects_attribute_access(self):
    chunk_str = (
        "Chunk(content=Content(text=Chunk.__init__.__globals__['__name__']))")
    with self.assertRaises(ValueError):
      parse_chunk_strings([chunk_str])


if __name__ == '__main__':
  unittest.main()
