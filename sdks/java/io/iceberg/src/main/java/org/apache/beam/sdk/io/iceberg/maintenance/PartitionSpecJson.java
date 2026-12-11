/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.io.iceberg.maintenance;

import java.util.HashSet;
import java.util.Set;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.types.TypeUtil;

/**
 * Encodes partition specs as JSON so they can be carried with maintenance elements and read even
 * after the spec is removed from table metadata.
 *
 * <p>A spec is encoded as the spec JSON plus the JSON of the schema it is bound to, pruned to the
 * spec's source fields so the encoded size does not grow with the width of the table schema.
 */
final class PartitionSpecJson {

  private PartitionSpecJson() {}

  /** Returns the JSON of {@code spec}. */
  static String specJson(PartitionSpec spec) {
    return PartitionSpecParser.toJson(spec);
  }

  /** Returns the JSON of the schema {@code spec} is bound to, pruned to its source fields. */
  static String schemaJson(PartitionSpec spec) {
    Set<Integer> sourceIds = new HashSet<>();
    for (PartitionField field : spec.fields()) {
      sourceIds.add(field.sourceId());
    }
    return SchemaParser.toJson(TypeUtil.select(spec.schema(), sourceIds));
  }

  /** Parses a spec encoded by {@link #specJson} and {@link #schemaJson}. */
  static PartitionSpec parse(String specJson, String schemaJson) {
    return PartitionSpecParser.fromJson(SchemaParser.fromJson(schemaJson), specJson);
  }
}
