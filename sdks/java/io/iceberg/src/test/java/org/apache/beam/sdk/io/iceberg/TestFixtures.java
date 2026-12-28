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
package org.apache.beam.sdk.io.iceberg;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.values.Row;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.io.ByteOrderValues;
import org.locationtech.jts.io.WKBWriter;

public class TestFixtures {
  /**
   * A catalog config without catalog properties, so it has no secret placeholders. Used to build
   * specs of tables that tests don't load from an {@link IcebergCatalogConfig}.
   */
  public static final IcebergCatalogConfig CATALOG_CONFIG_WITHOUT_PROPERTIES =
      IcebergCatalogConfig.builder().setCatalogName("test_catalog").build();

  /** Returns the {@link SerializableTableSpec} of a table without secret placeholders. */
  public static SerializableTableSpec tableSpec(TableIdentifier tableId, Table table) {
    return SerializableTableSpec.fromTable(
        IcebergUtils.tableIdentifierToString(tableId), table, CATALOG_CONFIG_WITHOUT_PROPERTIES);
  }

  /**
   * Like {@link #tableSpec(TableIdentifier, Table)}, using {@link Table#name()} as the table
   * identifier string.
   */
  public static SerializableTableSpec tableSpec(Table table) {
    return SerializableTableSpec.fromTable(table.name(), table, CATALOG_CONFIG_WITHOUT_PROPERTIES);
  }

  public static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()), optional(2, "data", Types.StringType.get()));

  public static final Schema NESTED_SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()),
          optional(2, "data", Types.StringType.get()),
          optional(
              3, "metadata", Types.StructType.of(optional(4, "source", Types.StringType.get()))));

  public static final List<Map<String, Object>> FILE1SNAPSHOT1_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 0L, "data", "clarification"),
          ImmutableMap.of("id", 1L, "data", "risky"),
          ImmutableMap.of("id", 2L, "data", "falafel"));
  public static final List<Map<String, Object>> FILE1SNAPSHOT2_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 3L, "data", "obscure"),
          ImmutableMap.of("id", 4L, "data", "secure"),
          ImmutableMap.of("id", 5L, "data", "feta"));
  public static final List<Map<String, Object>> FILE1SNAPSHOT3_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 6L, "data", "brainy"),
          ImmutableMap.of("id", 7L, "data", "film"),
          ImmutableMap.of("id", 8L, "data", "feta"));
  public static final List<Map<String, Object>> FILE1SNAPSHOT4_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 9L, "data", "clammy"),
          ImmutableMap.of("id", 10L, "data", "evacuate"),
          ImmutableMap.of("id", 11L, "data", "tissue"));
  public static final List<Map<String, Object>> FILE2SNAPSHOT1_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 12L, "data", "radical"),
          ImmutableMap.of("id", 13L, "data", "collocation"),
          ImmutableMap.of("id", 14L, "data", "book"));
  public static final List<Map<String, Object>> FILE2SNAPSHOT2_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 15L, "data", "cake"),
          ImmutableMap.of("id", 16L, "data", "intrinsic"),
          ImmutableMap.of("id", 17L, "data", "paper"));
  public static final List<Map<String, Object>> FILE2SNAPSHOT3_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 18L, "data", "ocean"),
          ImmutableMap.of("id", 19L, "data", "holistic"),
          ImmutableMap.of("id", 20L, "data", "preventative"));
  public static final List<Map<String, Object>> FILE2SNAPSHOT4_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 21L, "data", "cloud"),
          ImmutableMap.of("id", 22L, "data", "zen"),
          ImmutableMap.of("id", 23L, "data", "sky"));
  public static final List<Map<String, Object>> FILE3SNAPSHOT1_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 24L, "data", "belleview"),
          ImmutableMap.of("id", 25L, "data", "overview"),
          ImmutableMap.of("id", 26L, "data", "tender"));

  public static final List<Map<String, Object>> FILE3SNAPSHOT2_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 30L, "data", "ripple"),
          ImmutableMap.of("id", 31L, "data", "coral"),
          ImmutableMap.of("id", 32L, "data", "tide"));
  public static final List<Map<String, Object>> FILE3SNAPSHOT3_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 33L, "data", "pebble"),
          ImmutableMap.of("id", 34L, "data", "lagoon"),
          ImmutableMap.of("id", 35L, "data", "warm"));
  public static final List<Map<String, Object>> FILE3SNAPSHOT4_DATA =
      ImmutableList.of(
          ImmutableMap.of("id", 27L, "data", "horizon"),
          ImmutableMap.of("id", 28L, "data", "blossom"),
          ImmutableMap.of("id", 29L, "data", "meadow"));

  /* First file in test table */
  public static final List<Record> FILE1SNAPSHOT1 =
      Lists.transform(FILE1SNAPSHOT1_DATA, d -> createRecord(SCHEMA, d));
  public static final List<Record> FILE1SNAPSHOT2 =
      Lists.transform(FILE1SNAPSHOT2_DATA, d -> createRecord(SCHEMA, d));
  public static final List<Record> FILE1SNAPSHOT3 =
      Lists.transform(FILE1SNAPSHOT3_DATA, d -> createRecord(SCHEMA, d));
  public static final List<Record> FILE1SNAPSHOT4 =
      Lists.transform(FILE1SNAPSHOT4_DATA, d -> createRecord(SCHEMA, d));

  /* Second file in test table */
  public static final List<Record> FILE2SNAPSHOT1 =
      Lists.transform(FILE2SNAPSHOT1_DATA, d -> createRecord(SCHEMA, d));
  public static final List<Record> FILE2SNAPSHOT2 =
      Lists.transform(FILE2SNAPSHOT2_DATA, d -> createRecord(SCHEMA, d));
  public static final List<Record> FILE2SNAPSHOT3 =
      Lists.transform(FILE2SNAPSHOT3_DATA, d -> createRecord(SCHEMA, d));
  public static final List<Record> FILE2SNAPSHOT4 =
      Lists.transform(FILE2SNAPSHOT4_DATA, d -> createRecord(SCHEMA, d));

  /* Third file in test table */
  public static final List<Record> FILE3SNAPSHOT1 =
      Lists.transform(FILE3SNAPSHOT1_DATA, d -> createRecord(SCHEMA, d));
  public static final List<Record> FILE3SNAPSHOT2 =
      Lists.transform(FILE3SNAPSHOT2_DATA, d -> createRecord(SCHEMA, d));
  public static final List<Record> FILE3SNAPSHOT3 =
      Lists.transform(FILE3SNAPSHOT3_DATA, d -> createRecord(SCHEMA, d));
  public static final List<Record> FILE3SNAPSHOT4 =
      Lists.transform(FILE3SNAPSHOT4_DATA, d -> createRecord(SCHEMA, d));

  public static final ImmutableList<Row> asRows(Iterable<Record> records) {
    ArrayList<Row> rows = new ArrayList<>();
    for (Record record : records) {
      rows.add(
          Row.withSchema(IcebergUtils.icebergSchemaToBeamSchema(SCHEMA))
              .withFieldValue("id", record.getField("id"))
              .withFieldValue("data", record.getField("data"))
              .build());
    }
    return ImmutableList.copyOf(rows);
  }

  public static Record createRecord(org.apache.iceberg.Schema schema, Map<String, Object> values) {
    return org.apache.iceberg.data.GenericRecord.create(schema).copy(values);
  }

  /** {@code POINT (x y)} in little-endian ISO WKB. */
  public static byte[] wkbPoint(double x, double y) {
    return new WKBWriter(2, ByteOrderValues.LITTLE_ENDIAN)
        .write(new GeometryFactory().createPoint(new Coordinate(x, y)));
  }
}
