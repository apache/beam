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
package org.apache.beam.io.debezium;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableMap;
import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnector;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import java.io.Serializable;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.io.debezium.DebeziumIO.ConnectorConfiguration;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.source.SourceRecord;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Test on the DebeziumIO. */
@RunWith(JUnit4.class)
public class DebeziumIOTest implements Serializable {

  private static final ConnectorConfiguration MYSQL_CONNECTOR_CONFIGURATION =
      ConnectorConfiguration.create()
          .withUsername("debezium")
          .withPassword("dbz")
          .withHostName("127.0.0.1")
          .withPort("3306")
          .withConnectorClass(MySqlConnector.class)
          .withConnectionProperty("database.server.id", "184054")
          .withConnectionProperty("database.server.name", "dbserver1")
          .withConnectionProperty(
              "schema.history.internal",
              KafkaSourceConsumerFn.DebeziumSDFDatabaseHistory.class.getName())
          .withConnectionProperty("include.schema.changes", "false");

  @Test
  public void testSourceMySqlConnectorValidConfiguration() {
    Map<String, String> configurationMap = MYSQL_CONNECTOR_CONFIGURATION.getConfigurationMap();

    Configuration debeziumConf = Configuration.from(configurationMap);
    Map<String, ConfigValue> validConfig = debeziumConf.validate(MySqlConnectorConfig.ALL_FIELDS);

    for (ConfigValue configValue : validConfig.values()) {
      assertTrue(configValue.errorMessages().isEmpty());
    }
  }

  @Test
  public void testSourceConnectorUsernamePassword() {
    String username = "debezium";
    String password = "dbz";
    ConnectorConfiguration configuration =
        MYSQL_CONNECTOR_CONFIGURATION.withUsername(username).withPassword(password);
    Map<String, String> configurationMap = configuration.getConfigurationMap();

    Configuration debeziumConf = Configuration.from(configurationMap);
    Map<String, ConfigValue> validConfig = debeziumConf.validate(MySqlConnectorConfig.ALL_FIELDS);

    for (ConfigValue configValue : validConfig.values()) {
      assertTrue(configValue.errorMessages().isEmpty());
    }
  }

  @Test
  public void testSourceConnectorNullPassword() {
    String username = "debezium";
    String password = null;

    assertThrows(
        IllegalArgumentException.class,
        () -> MYSQL_CONNECTOR_CONFIGURATION.withUsername(username).withPassword(password));
  }

  @Test
  public void testSourceConnectorNullUsernameAndPassword() {
    String username = null;
    String password = null;

    assertThrows(
        IllegalArgumentException.class,
        () -> MYSQL_CONNECTOR_CONFIGURATION.withUsername(username).withPassword(password));
  }

  @Test
  public void testReadWithStartOffsetStoresOffset() {
    Map<String, Object> offset = ImmutableMap.of("file", "mysql-bin.000003", "pos", 156L);
    DebeziumIO.Read<String> read =
        DebeziumIO.<String>read()
            .withConnectorConfiguration(MYSQL_CONNECTOR_CONFIGURATION)
            .withStartOffset(offset);
    assertEquals(offset, read.getStartOffset());
  }

  @Test
  public void testReadWithoutStartOffsetIsNull() {
    DebeziumIO.Read<String> read =
        DebeziumIO.<String>read().withConnectorConfiguration(MYSQL_CONNECTOR_CONFIGURATION);
    assertNull(read.getStartOffset());
  }

  @Test
  public void testReadWithNullStartOffsetThrows() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            DebeziumIO.<String>read()
                .withConnectorConfiguration(MYSQL_CONNECTOR_CONFIGURATION)
                .withStartOffset(null));
  }

  @Test
  public void testGetInitialRestrictionUsesStartOffset() throws Exception {
    Map<String, Object> offset = ImmutableMap.of("file", "mysql-bin.000003", "pos", 156L);
    DebeziumIO.Read<String> spec =
        DebeziumIO.<String>read()
            .withConnectorConfiguration(MYSQL_CONNECTOR_CONFIGURATION)
            .withStartOffset(offset);
    KafkaSourceConsumerFn<String> fn = new KafkaSourceConsumerFn<>(MySqlConnector.class, spec);
    KafkaSourceConsumerFn.OffsetHolder restriction = fn.getInitialRestriction(null);
    assertEquals(offset, restriction.offset);
  }

  @Test
  public void testGetInitialRestrictionWithoutStartOffsetIsNull() throws Exception {
    DebeziumIO.Read<String> spec =
        DebeziumIO.<String>read().withConnectorConfiguration(MYSQL_CONNECTOR_CONFIGURATION);
    KafkaSourceConsumerFn<String> fn = new KafkaSourceConsumerFn<>(MySqlConnector.class, spec);
    KafkaSourceConsumerFn.OffsetHolder restriction = fn.getInitialRestriction(null);
    assertNull(restriction.offset);
  }

  // ---- OffsetRetainer tests -----------------------------------------------

  /** Minimal in-memory retainer used only in tests. */
  @SuppressWarnings("unused")
  private static class InMemoryOffsetRetainer implements OffsetRetainer {
    private final @Nullable Map<String, Object> loadResult;
    private @Nullable Map<String, Object> lastSaved;

    InMemoryOffsetRetainer(@Nullable Map<String, Object> loadResult) {
      this.loadResult = loadResult;
    }

    @Override
    public @Nullable Map<String, Object> loadOffset() {
      return loadResult;
    }

    @Override
    public void saveOffset(Map<String, Object> offset) {
      lastSaved = new HashMap<>(offset);
    }
  }

  @Test
  public void testWithOffsetRetainerStoresRetainer() {
    InMemoryOffsetRetainer retainer = new InMemoryOffsetRetainer(null);
    DebeziumIO.Read<String> read =
        DebeziumIO.<String>read()
            .withConnectorConfiguration(MYSQL_CONNECTOR_CONFIGURATION)
            .withOffsetRetainer(retainer);
    assertNotNull(read.getOffsetRetainer());
  }

  @Test
  public void testWithNullOffsetRetainerThrows() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            DebeziumIO.<String>read()
                .withConnectorConfiguration(MYSQL_CONNECTOR_CONFIGURATION)
                .withOffsetRetainer(null));
  }

  @Test
  public void testGetInitialRestrictionUsesRetainerOffset() throws Exception {
    Map<String, Object> savedOffset = ImmutableMap.of("lsn", 28160840L);
    DebeziumIO.Read<String> spec =
        DebeziumIO.<String>read()
            .withConnectorConfiguration(MYSQL_CONNECTOR_CONFIGURATION)
            .withOffsetRetainer(new InMemoryOffsetRetainer(savedOffset));
    KafkaSourceConsumerFn<String> fn = new KafkaSourceConsumerFn<>(MySqlConnector.class, spec);
    KafkaSourceConsumerFn.OffsetHolder restriction = fn.getInitialRestriction(null);
    assertEquals(savedOffset, restriction.offset);
  }

  @Test
  public void testRetainerTakesPriorityOverWithStartOffset() throws Exception {
    Map<String, Object> retainerOffset = ImmutableMap.of("lsn", 99L);
    Map<String, Object> explicitOffset = ImmutableMap.of("lsn", 1L);
    DebeziumIO.Read<String> spec =
        DebeziumIO.<String>read()
            .withConnectorConfiguration(MYSQL_CONNECTOR_CONFIGURATION)
            .withStartOffset(explicitOffset)
            .withOffsetRetainer(new InMemoryOffsetRetainer(retainerOffset));
    KafkaSourceConsumerFn<String> fn = new KafkaSourceConsumerFn<>(MySqlConnector.class, spec);
    KafkaSourceConsumerFn.OffsetHolder restriction = fn.getInitialRestriction(null);
    assertEquals(retainerOffset, restriction.offset);
  }

  @Test
  public void testRetainerFallsBackToWithStartOffsetWhenLoadReturnsNull() throws Exception {
    Map<String, Object> explicitOffset = ImmutableMap.of("lsn", 1L);
    DebeziumIO.Read<String> spec =
        DebeziumIO.<String>read()
            .withConnectorConfiguration(MYSQL_CONNECTOR_CONFIGURATION)
            .withStartOffset(explicitOffset)
            // Retainer has no saved offset yet (returns null).
            .withOffsetRetainer(new InMemoryOffsetRetainer(null));
    KafkaSourceConsumerFn<String> fn = new KafkaSourceConsumerFn<>(MySqlConnector.class, spec);
    KafkaSourceConsumerFn.OffsetHolder restriction = fn.getInitialRestriction(null);
    assertEquals(explicitOffset, restriction.offset);
  }

  @Test
  public void testReadAsJsonWithFullMetadata() throws Exception {
    SourceRecord record =
        SourceRecordJsonTest.buildEnvelopeRecord(SourceRecordJsonTest.postgresSource(), "u");
    SourceRecordMapper<String> fn =
        DebeziumIO.readAsJson().withFullMetadata(true).resolveFormatFunction();
    assertEquals(new SourceRecordJson(record, true).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testReadAsJsonWithoutFullMetadata() {
    DebeziumIO.Read<String> read = DebeziumIO.readAsJson();
    assertSame(read.getFormatFunction(), read.resolveFormatFunction());
  }

  @Test
  public void testFullMetadataWithCustomFormatFunctionThrows() {
    DebeziumIO.Read<String> read =
        DebeziumIO.<String>read()
            .withFormatFunction(sourceRecord -> sourceRecord.toString())
            .withFullMetadata(true);
    assertThrows(IllegalArgumentException.class, read::resolveFormatFunction);
  }

  @Test
  public void testBuildExternalWithFullMetadata() throws Exception {
    DebeziumTransformRegistrar.ReadBuilder.Configuration config =
        new DebeziumTransformRegistrar.ReadBuilder.Configuration();
    config.setUsername("user");
    config.setPassword("pass");
    config.setHost("localhost");
    config.setPort("3306");
    config.setConnectorClass("MySQL");
    config.setFullMetadata(true);
    DebeziumIO.Read<String> read =
        (DebeziumIO.Read<String>)
            new DebeziumTransformRegistrar.ReadBuilder().buildExternal(config);
    SourceRecord record =
        SourceRecordJsonTest.buildEnvelopeRecord(SourceRecordJsonTest.postgresSource(), "u");
    assertEquals(
        new SourceRecordJson(record, true).toJson(),
        read.resolveFormatFunction().mapSourceRecord(record));
  }

  @Test
  public void testReadAsJsonWithSchemaChangeEvents() throws Exception {
    SourceRecord record = SourceRecordJsonTest.buildSchemaChangeRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.readAsJson().withSchemaChangeEvents(true).resolveFormatFunction();
    assertEquals(new SourceRecordJson(record, false, true).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testReadAsJsonWithoutSchemaChangeEvents() {
    DebeziumIO.Read<String> read = DebeziumIO.readAsJson().withSchemaChangeEvents(false);
    assertSame(read.getFormatFunction(), read.resolveFormatFunction());
  }

  @Test
  public void testReadAsJsonWithFullMetadataAndSchemaChangeEvents() throws Exception {
    SourceRecord record = SourceRecordJsonTest.buildSchemaChangeRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.readAsJson()
            .withFullMetadata(true)
            .withSchemaChangeEvents(true)
            .resolveFormatFunction();
    assertEquals(new SourceRecordJson(record, true, true).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testSchemaChangeEventsWithCustomFormatFunctionThrows() {
    DebeziumIO.Read<String> read =
        DebeziumIO.<String>read()
            .withFormatFunction(sourceRecord -> sourceRecord.toString())
            .withSchemaChangeEvents(true);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, read::resolveFormatFunction);
    assertEquals(
        "withSchemaChangeEvents(true) only applies to readAsJson() / SourceRecordJsonMapper",
        e.getMessage());
  }

  @Test
  public void testSchemaChangeEventsKeepsFullMetadataOfFormatFunction() throws Exception {
    SourceRecord record = SourceRecordJsonTest.buildSchemaChangeRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(true))
            .withSchemaChangeEvents(true)
            .resolveFormatFunction();
    assertEquals(new SourceRecordJson(record, true, true).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testFullMetadataKeepsSchemaChangeEventsOfFormatFunction() throws Exception {
    SourceRecord record = SourceRecordJsonTest.buildSchemaChangeRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(false, true))
            .withFullMetadata(true)
            .resolveFormatFunction();
    assertEquals(new SourceRecordJson(record, true, true).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testReadFlagOverridesFormatFunction() throws Exception {
    SourceRecord record = SourceRecordJsonTest.buildSchemaChangeRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(true, true))
            .withFullMetadata(false)
            .resolveFormatFunction();
    assertEquals(new SourceRecordJson(record, false, true).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testReadSchemaChangeEventsFlagOverridesFormatFunction() throws Exception {
    SourceRecord record = SourceRecordJsonTest.buildSchemaChangeRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(true, true))
            .withSchemaChangeEvents(false)
            .resolveFormatFunction();
    assertEquals(new SourceRecordJson(record, true, false).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testReadFlagsBothFalseOverrideFormatFunction() throws Exception {
    SourceRecord record = SourceRecordJsonTest.buildSchemaChangeRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(true, true))
            .withFullMetadata(false)
            .withSchemaChangeEvents(false)
            .resolveFormatFunction();
    assertEquals(new SourceRecordJson(record, false, false).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testReadFlagMatchingFormatFunctionIsUnchanged() {
    DebeziumIO.Read<String> read =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(true, true))
            .withFullMetadata(true)
            .withSchemaChangeEvents(true);
    assertSame(read.getFormatFunction(), read.resolveFormatFunction());
  }

  @Test
  public void testFormatFunctionWithoutReadFlagsIsUnchanged() {
    DebeziumIO.Read<String> read =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(true, true));
    assertSame(read.getFormatFunction(), read.resolveFormatFunction());
  }

  @Test
  public void testBuildExternalWithSchemaChangeEvents() throws Exception {
    DebeziumTransformRegistrar.ReadBuilder.Configuration config =
        new DebeziumTransformRegistrar.ReadBuilder.Configuration();
    config.setUsername("user");
    config.setPassword("pass");
    config.setHost("localhost");
    config.setPort("3306");
    config.setConnectorClass("MySQL");
    config.setSchemaChangeEvents(true);
    DebeziumIO.Read<String> read =
        (DebeziumIO.Read<String>)
            new DebeziumTransformRegistrar.ReadBuilder().buildExternal(config);
    SourceRecord record = SourceRecordJsonTest.buildSchemaChangeRecord();
    assertEquals(
        new SourceRecordJson(record, false, true).toJson(),
        read.resolveFormatFunction().mapSourceRecord(record));
  }

  @Test
  public void testReadAsJsonWithHeartbeatEvents() throws Exception {
    SourceRecord record = SourceRecordJsonTest.buildHeartbeatRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.readAsJson().withHeartbeatEvents(true).resolveFormatFunction();
    assertEquals(
        new SourceRecordJson(record, false, false, true).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testReadAsJsonWithoutHeartbeatEvents() {
    DebeziumIO.Read<String> read = DebeziumIO.readAsJson().withHeartbeatEvents(false);
    assertSame(read.getFormatFunction(), read.resolveFormatFunction());
  }

  @Test
  public void testHeartbeatEventsWithCustomFormatFunctionThrows() {
    DebeziumIO.Read<String> read =
        DebeziumIO.<String>read()
            .withFormatFunction(sourceRecord -> sourceRecord.toString())
            .withHeartbeatEvents(true);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, read::resolveFormatFunction);
    assertEquals(
        "withHeartbeatEvents(true) only applies to readAsJson() / SourceRecordJsonMapper",
        e.getMessage());
  }

  @Test
  public void testHeartbeatEventsKeepsFlagsOfFormatFunction() throws Exception {
    SourceRecord record = SourceRecordJsonTest.buildSchemaChangeRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(true, true))
            .withHeartbeatEvents(true)
            .resolveFormatFunction();
    assertEquals(new SourceRecordJson(record, true, true).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testSchemaChangeEventsKeepsHeartbeatEventsOfFormatFunction() throws Exception {
    SourceRecord record = SourceRecordJsonTest.buildHeartbeatRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(false, false, true))
            .withSchemaChangeEvents(true)
            .resolveFormatFunction();
    assertEquals(
        new SourceRecordJson(record, false, true, true).toJson(), fn.mapSourceRecord(record));
  }

  @Test
  public void testReadHeartbeatEventsFlagOverridesFormatFunction() {
    SourceRecord record = SourceRecordJsonTest.buildHeartbeatRecord();
    SourceRecordMapper<String> fn =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(true, true, true))
            .withHeartbeatEvents(false)
            .resolveFormatFunction();
    assertThrows(IllegalArgumentException.class, () -> fn.mapSourceRecord(record));
  }

  @Test
  public void testReadHeartbeatEventsFlagMatchingFormatFunctionIsUnchanged() {
    DebeziumIO.Read<String> read =
        DebeziumIO.<String>read()
            .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper(true, true, true))
            .withHeartbeatEvents(true);
    assertSame(read.getFormatFunction(), read.resolveFormatFunction());
  }

  @Test
  public void testBuildExternalWithHeartbeatEvents() throws Exception {
    DebeziumTransformRegistrar.ReadBuilder.Configuration config =
        new DebeziumTransformRegistrar.ReadBuilder.Configuration();
    config.setUsername("user");
    config.setPassword("pass");
    config.setHost("localhost");
    config.setPort("3306");
    config.setConnectorClass("MySQL");
    config.setHeartbeatEvents(true);
    DebeziumIO.Read<String> read =
        (DebeziumIO.Read<String>)
            new DebeziumTransformRegistrar.ReadBuilder().buildExternal(config);
    SourceRecord record = SourceRecordJsonTest.buildHeartbeatRecord();
    assertEquals(
        new SourceRecordJson(record, false, false, true).toJson(),
        read.resolveFormatFunction().mapSourceRecord(record));
  }

  @Test
  public void testBuildExternalThrowsOnMalformedStartOffsetEntry() {
    DebeziumTransformRegistrar.ReadBuilder.Configuration config =
        new DebeziumTransformRegistrar.ReadBuilder.Configuration();
    config.setUsername("user");
    config.setPassword("pass");
    config.setHost("localhost");
    config.setPort("3306");
    config.setConnectorClass("MySQL");
    config.setStartOffset(Arrays.asList("lsn=100", "no-equals-sign"));
    assertThrows(
        IllegalArgumentException.class,
        () -> new DebeziumTransformRegistrar.ReadBuilder().buildExternal(config));
  }
}
