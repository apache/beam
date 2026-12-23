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
package org.apache.beam.sdk.io.clickhouse;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Public API validation and serialization, without a database connection. */
@RunWith(JUnit4.class)
public class ClickHouseReadTest {
  private static final String URL = "http://unreachable.invalid:8123";
  private static final Schema SCHEMA = Schema.builder().addStringField("event_type").build();

  private static ClickHouseIO.Read read() {
    return ClickHouseIO.read(URL, "events", new Properties());
  }

  private static ClickHouseIO.Read queryRead() {
    return read().withQuery("SELECT event_type FROM events").withSchema(SCHEMA);
  }

  private static ClickHouseIO.Read tableRead(long lower, long upper, int count) {
    return read()
        .withTable("events")
        .withSchema(SCHEMA)
        .withPartitioning(
            ClickHouseIO.PartitionStrategy.longRange("id", lower, upper).withNumPartitions(count));
  }

  private static void assertInvalid(ClickHouseIO.Read read, String message) {
    IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> Pipeline.create().apply(read));
    assertTrue(error.getMessage(), error.getMessage().contains(message));
  }

  @Test
  public void queryConfigurationDoesNotConnect() {
    ClickHouseIO.Read read = queryRead();
    read.validateConfiguration();
    assertEquals(URL, read.clickHouseUrl());
    assertEquals("events", read.database());
    assertNull(read.partitioning());
    assertNull(read.table());
  }

  @Test
  public void tableConfigurationAllowsPartitionKeyOutsideOutputSchema() {
    ClickHouseIO.Read read = tableRead(0, 100, 4);
    read.validateConfiguration();
    assertEquals("id", read.partitioning().column());
    assertEquals(4, read.partitioning().numPartitions());
    assertEquals(SCHEMA, read.schema());
  }

  @Test
  public void strategyAndTransformsAreImmutableAndSerializable() {
    ClickHouseIO.PartitionStrategy original =
        ClickHouseIO.PartitionStrategy.longRange("id", 0, 100);
    ClickHouseIO.PartitionStrategy changed = original.withNumPartitions(4);
    assertEquals(1, original.numPartitions());
    assertEquals(4, changed.numPartitions());
    assertEquals(changed, SerializableUtils.clone(changed));
    ClickHouseIO.Read base = read();
    ClickHouseIO.Read configured =
        base.withTable("events").withSchema(SCHEMA).withPartitioning(changed);
    assertNull(base.table());
    assertNull(base.schema());
    assertNull(base.partitioning());
    assertEquals(configured, SerializableUtils.clone(configured));
  }

  @Test
  public void propertiesAreCopiedIncludingDefaults() {
    Properties defaults = new Properties();
    defaults.setProperty("socket_timeout", "1000");
    Properties supplied = new Properties(defaults);
    supplied.setProperty("password", "private-password");
    ClickHouseIO.Read read = ClickHouseIO.read(URL, "events", supplied);
    supplied.setProperty("password", "changed");
    defaults.setProperty("socket_timeout", "2000");
    assertEquals("private-password", read.properties().getProperty("password"));
    assertEquals("1000", read.properties().getProperty("socket_timeout"));
    Properties returned = read.properties();
    returned.setProperty("password", "another");
    assertEquals("private-password", read.properties().getProperty("password"));
  }

  @Test
  public void propertyConflictsOmitValuesAndMatchingValuesAreAllowed() {
    Properties first = new Properties();
    first.setProperty("password", "private-first");
    ClickHouseIO.Read read = ClickHouseIO.read(URL, "events", first);
    read.withProperties(first);
    Properties second = new Properties();
    second.setProperty("password", "private-second");
    IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> read.withProperties(second));
    assertFalse(error.toString().contains("private-first"));
    assertFalse(error.toString().contains("private-second"));
    assertThrows(IllegalArgumentException.class, () -> read.withProperties(null));
    assertThrows(IllegalArgumentException.class, () -> ClickHouseIO.read(URL, "events", null));
  }

  @Test
  public void invalidEndpointsRejectCredentialsAndJdbcSyntaxWithoutLeakingValues() {
    for (String endpoint :
        Arrays.asList(
            "jdbc:clickhouse://localhost/events?password=private-password",
            "http://user:private-password@localhost",
            "ftp://localhost",
            "http://bad host?password=private-password",
            "http://localhost/events",
            "http://localhost?password=private-password",
            "http://localhost/#private-password",
            "http://localhost:99999")) {
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class,
              () -> ClickHouseIO.read(endpoint, "events", new Properties()));
      assertFalse(error.toString().contains("private-password"));
      assertNull(error.getCause());
    }
    assertThrows(
        IllegalArgumentException.class, () -> ClickHouseIO.read(null, "events", new Properties()));
    assertThrows(
        IllegalArgumentException.class, () -> ClickHouseIO.read(URL, " ", new Properties()));
    ClickHouseIO.read("https://localhost:8443/", "events", new Properties());
  }

  @Test
  public void displayDataAndToStringOmitCredentialsAndSql() {
    Properties properties = new Properties();
    properties.setProperty("password", "a");
    ClickHouseIO.Read read = tableRead(0, 100, 4).withProperties(properties);
    DisplayData data = DisplayData.from(read);
    Map<String, Object> values = new HashMap<>();
    data.items().forEach(item -> values.put(item.getKey(), item.getValue()));
    assertEquals(URL, values.get("url"));
    assertEquals("events", values.get("database"));
    assertEquals("id", values.get("partitionColumn"));
    assertEquals(0L, values.get("lowerBound"));
    assertEquals(100L, values.get("upperBound"));
    assertEquals(4L, values.get("numPartitions"));
    assertFalse(values.containsKey("password"));
    properties.setProperty("password", "private-password");
    ClickHouseIO.Read query =
        queryRead().withProperties(properties).withQuery("SELECT 'private-sql'");
    String diagnostic = query.toString() + DisplayData.from(query);
    assertFalse(diagnostic.contains("private-password"));
    assertFalse(diagnostic.contains("private-sql"));
  }

  @Test
  public void schemaAndExactlyOneModeAreRequired() {
    assertInvalid(read().withQuery("SELECT 1"), "schema is required");
    assertInvalid(read().withTable("events"), "schema is required");
    assertInvalid(queryRead().withSchema(Schema.builder().build()), "at least one field");
    assertInvalid(read().withSchema(SCHEMA), "Exactly one");
    assertInvalid(queryRead().withTable("events"), "Exactly one");
    assertInvalid(tableRead(0, 100, 4).withQuery("SELECT 1"), "Exactly one");
    assertInvalid(queryRead().withQuery(" "), "must not be blank");
  }

  @Test
  public void partitioningIsRequiredOnlyInTableMode() {
    assertInvalid(read().withSchema(SCHEMA).withTable("events"), "partition strategy");
    assertInvalid(
        queryRead().withPartitioning(ClickHouseIO.PartitionStrategy.longRange("id", 0, 1)),
        "only with withTable()");
  }

  @Test
  public void invalidNamesBoundsAndCountsFailLocally() {
    assertInvalid(tableRead(0, 1, 1).withTable(" "), "Table name");
    assertInvalid(tableRead(0, 1, 1).withTable("sensitive\0name"), "NUL");
    assertInvalid(
        tableRead(0, 1, 1).withPartitioning(ClickHouseIO.PartitionStrategy.longRange("", 0, 1)),
        "Partition column name");
    assertInvalid(
        queryRead().withSchema(Schema.builder().addStringField(" ").build()), "Output field name");
    assertInvalid(tableRead(101, 100, 4), "Lower bound");
    assertInvalid(tableRead(0, 100, 0), "Partition count");
    assertInvalid(tableRead(0, 100, -1), "Partition count");
  }

  @Test
  public void cardinalityOverflowIsRejectedAndExtremeEqualBoundsAreAccepted() {
    for (long[] bounds :
        new long[][] {
          {Long.MIN_VALUE, Long.MAX_VALUE}, {0, Long.MAX_VALUE}, {Long.MIN_VALUE, -1}
        }) {
      assertInvalid(tableRead(bounds[0], bounds[1], 1), "v1 implementation restriction");
    }
    for (long endpoint : new long[] {Long.MIN_VALUE, 0, Long.MAX_VALUE}) {
      tableRead(endpoint, endpoint, Integer.MAX_VALUE).validateConfiguration();
    }
    tableRead(1, Long.MAX_VALUE, Integer.MAX_VALUE).validateConfiguration();
  }

  @Test
  public void expansionAttachesSchemaWithoutContactingDatabase() {
    for (ClickHouseIO.Read read :
        Arrays.asList(queryRead(), tableRead(1, Long.MAX_VALUE, Integer.MAX_VALUE))) {
      PCollection<Row> rows = Pipeline.create().apply(read);
      assertEquals(SCHEMA, rows.getSchema());
      assertEquals(PCollection.IsBounded.BOUNDED, rows.isBounded());
    }
  }
}
