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

from apache_beam.coders import registry
from apache_beam.coders.row_coder import RowCoder
from apache_beam.ml.rag.ingestion.jdbc_common import ConnectionConfig
from apache_beam.ml.rag.ingestion.postgres import PostgresVectorWriterConfig
from apache_beam.ml.rag.ingestion.postgres_common import ColumnSpecsBuilder
from apache_beam.ml.rag.types import Content
from apache_beam.ml.rag.types import EmbeddableItem
from apache_beam.ml.rag.types import Embedding


class PostgresVectorWriterConfigTest(unittest.TestCase):
  def setUp(self):
    self.conn = ConnectionConfig(
        jdbc_url="jdbc:postgresql://localhost:5432/testdb",
        username="user",
        password="password")

  def test_schema_qualified_and_hyphenated_table_name(self):
    for table_name, expected_type_name in [
        ("public.embeddings", "VectorRecord_public_embeddings"),
        ("my-schema.my-embeddings", "VectorRecord_my_schema_my_embeddings"),
    ]:
      with self.subTest(table_name=table_name):
        config = PostgresVectorWriterConfig(
            connection_config=self.conn, table_name=table_name)
        qb = config.query_builder
        self.assertEqual(qb.record_type.__name__, expected_type_name)
        self.assertEqual(qb.table_name, table_name)
        self.assertIn(f"INSERT INTO {table_name}", qb.build_insert())

        item = EmbeddableItem(
            id="1",
            content=Content(text="hello"),
            embedding=Embedding(dense_embedding=[0.1, 0.2]),
            metadata={"source": "doc"})
        record = qb.create_converter()(item)
        coder = registry.get_coder(qb.record_type)
        self.assertIsInstance(coder, RowCoder)
        self.assertEqual(coder.decode(coder.encode(record)), record)

  def test_column_specs_none_uses_defaults(self):
    config = PostgresVectorWriterConfig(
        connection_config=self.conn, table_name="embeddings", column_specs=None)
    expected_cols = [
        c.column_name for c in ColumnSpecsBuilder.with_defaults().build()
    ]
    actual_cols = [c.column_name for c in config.query_builder.column_specs]
    self.assertEqual(actual_cols, expected_cols)

  def test_duplicate_column_names_raises(self):
    specs = (
        ColumnSpecsBuilder().with_id_spec(column_name="dup").with_content_spec(
            column_name="dup").build())
    with self.assertRaisesRegex(ValueError, "Duplicate column names"):
      PostgresVectorWriterConfig(
          connection_config=self.conn,
          table_name="embeddings",
          column_specs=specs)


if __name__ == '__main__':
  unittest.main()
