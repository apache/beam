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
package org.apache.beam.sdk.managed;

import static org.apache.beam.sdk.managed.ManagedSchemaTransformProvider.ManagedConfig;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.managed.testing.TestSchemaTransformProvider;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.testing.ExpectedLogs;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ManagedSchemaTransformProviderTest {
  @Rule public transient ExpectedException thrown = ExpectedException.none();
  @Rule public transient TemporaryFolder tempFolder = new TemporaryFolder();

  @Rule
  public transient ExpectedLogs expectedLogs =
      ExpectedLogs.none(ManagedSchemaTransformProvider.class);

  private static final List<String> MANAGED_JDBC_IDENTIFIERS =
      Arrays.asList(
          "beam:schematransform:org.apache.beam:postgres_read:v1",
          "beam:schematransform:org.apache.beam:postgres_write:v1",
          "beam:schematransform:org.apache.beam:mysql_read:v1",
          "beam:schematransform:org.apache.beam:mysql_write:v1",
          "beam:schematransform:org.apache.beam:sql_server_read:v1",
          "beam:schematransform:org.apache.beam:sql_server_write:v1");

  private static final Schema JDBC_TEST_SCHEMA =
      Schema.builder()
          .addStringField("jdbc_url")
          .addNullableStringField("location")
          .addNullableStringField("driver_jars")
          .addNullableStringField("driver_class_name")
          .build();

  @Test
  public void testFailWhenNoConfigSpecified() {
    ManagedSchemaTransformProvider.ManagedConfig config =
        ManagedSchemaTransformProvider.ManagedConfig.builder()
            .setTransformIdentifier("some identifier")
            .build();

    thrown.expect(IllegalArgumentException.class);
    thrown.expectMessage("Please specify a config or a config URL, but not both");
    config.validate();
  }

  @Test
  public void testGetConfigRowFromYamlString() {
    String yamlString = "extra_string: abc\n" + "extra_integer: 123";
    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier(TestSchemaTransformProvider.IDENTIFIER)
            .setConfig(yamlString)
            .build();

    Row expectedRow =
        Row.withSchema(TestSchemaTransformProvider.SCHEMA)
            .withFieldValue("extra_string", "abc")
            .withFieldValue("extra_integer", 123)
            .build();

    Row returnedRow =
        ManagedSchemaTransformProvider.getRowConfig(config, TestSchemaTransformProvider.SCHEMA);

    assertEquals(expectedRow, returnedRow);
  }

  @Test
  public void testGetConfigRowFromYamlFile() throws URISyntaxException {
    String yamlConfigPath =
        Paths.get(getClass().getClassLoader().getResource("test_config.yaml").toURI())
            .toFile()
            .getAbsolutePath();
    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier(TestSchemaTransformProvider.IDENTIFIER)
            .setConfigUrl(yamlConfigPath)
            .build();
    Schema configSchema = new TestSchemaTransformProvider().configurationSchema();
    Row expectedRow =
        Row.withSchema(configSchema)
            .withFieldValue("extra_string", "abc")
            .withFieldValue("extra_integer", 123)
            .build();
    Row configRow =
        ManagedSchemaTransformProvider.getRowConfig(config, TestSchemaTransformProvider.SCHEMA);

    assertEquals(expectedRow, configRow);
  }

  @Test
  public void testBuildWithYamlString() {
    String yamlString = "extra_string: abc\n" + "extra_integer: 123";

    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier(TestSchemaTransformProvider.IDENTIFIER)
            .setConfig(yamlString)
            .build();

    new ManagedSchemaTransformProvider(null).from(config);
  }

  @Test
  public void testBuildWithYamlFile() throws URISyntaxException {
    String yamlConfigPath =
        Paths.get(getClass().getClassLoader().getResource("test_config.yaml").toURI())
            .toFile()
            .getAbsolutePath();

    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier(TestSchemaTransformProvider.IDENTIFIER)
            .setConfigUrl(yamlConfigPath)
            .build();

    new ManagedSchemaTransformProvider(null).from(config);
  }

  @Test
  public void testExpandDoesNotLogConfigurationValues() {
    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier(TestSchemaTransformProvider.IDENTIFIER)
            .setConfig("extra_string: secret-value\nextra_integer: 123")
            .build();

    SchemaTransform transform = new ManagedSchemaTransformProvider(null).from(config);
    PCollection<Row> input =
        Pipeline.create().apply(Create.empty(Schema.builder().addStringField("str").build()));
    transform.expand(PCollectionRowTuple.of("input", input));

    expectedLogs.verifyDebug("extra_string");
    expectedLogs.verifyNotLogged("secret-value");
  }

  @Test
  public void testDiscoverTestProvider() {
    ManagedSchemaTransformProvider provider =
        new ManagedSchemaTransformProvider(Arrays.asList(TestSchemaTransformProvider.IDENTIFIER));

    assertTrue(provider.getAllProviders().containsKey(TestSchemaTransformProvider.IDENTIFIER));
  }

  @Test
  public void testDefaultConstructorRestrictsToSupportedManagedIdentifiers() {
    ManagedSchemaTransformProvider defaultProvider = new ManagedSchemaTransformProvider();
    assertFalse(
        defaultProvider.getAllProviders().containsKey(TestSchemaTransformProvider.IDENTIFIER));

    ManagedConfig nonManagedConfig =
        ManagedConfig.builder()
            .setTransformIdentifier(TestSchemaTransformProvider.IDENTIFIER)
            .setConfig("extra_string: abc\nextra_integer: 123")
            .build();
    assertThrows(NullPointerException.class, () -> defaultProvider.from(nonManagedConfig));

    ManagedConfig rawJdbcConfig =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:jdbc_read:v1")
            .setConfig("jdbc_url: jdbc:postgresql://host/db\nlocation: tbl")
            .build();
    assertThrows(NullPointerException.class, () -> defaultProvider.from(rawJdbcConfig));

    ManagedConfig rawJdbcWriteConfig =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:jdbc_write:v1")
            .setConfig("jdbc_url: jdbc:postgresql://host/db\nlocation: tbl")
            .build();
    assertThrows(NullPointerException.class, () -> defaultProvider.from(rawJdbcWriteConfig));
  }

  @Test
  public void testGetDeniedConfigsLoadsJdbcDenylist() {
    Map<String, Set<String>> deniedConfigs = ManagedSchemaTransformProvider.getDeniedConfigs();
    Set<String> expectedDenied = ImmutableSet.of("driver_class_name", "driver_jars");
    for (String jdbcIdentifier : MANAGED_JDBC_IDENTIFIERS) {
      assertEquals(expectedDenied, deniedConfigs.get(jdbcIdentifier));
    }
  }

  @Test
  public void testGetRowConfigFiltersOutDeniedJdbcParams() {
    for (String jdbcIdentifier : MANAGED_JDBC_IDENTIFIERS) {
      ManagedConfig config =
          ManagedConfig.builder()
              .setTransformIdentifier(jdbcIdentifier)
              .setConfig(
                  "jdbc_url: jdbc:postgresql://host/db\n"
                      + "location: tbl\n"
                      + "driver_jars: gs://my-bucket/custom-driver.jar\n"
                      + "driver_class_name: com.example.CustomDriver\n")
              .build();
      Row row = ManagedSchemaTransformProvider.getRowConfig(config, JDBC_TEST_SCHEMA);
      assertEquals("jdbc:postgresql://host/db", row.getString("jdbc_url"));
      assertEquals("tbl", row.getString("location"));
      assertNull(row.getString("driver_jars"));
      assertNull(row.getString("driver_class_name"));
    }
  }

  @Test
  public void testGetRowConfigFiltersOutDeniedJdbcParamsFromConfigUrl() throws IOException {
    Path yamlFile = tempFolder.newFile("custom_jdbc_config.yaml").toPath();
    Files.write(
        yamlFile,
        ("jdbc_url: jdbc:postgresql://host/db\n"
                + "location: tbl\n"
                + "driver_jars: gs://my-bucket/custom-driver.jar\n"
                + "driver_class_name: com.example.CustomDriver\n")
            .getBytes(StandardCharsets.UTF_8));

    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:postgres_read:v1")
            .setConfigUrl(yamlFile.toAbsolutePath().toString())
            .build();
    Row row = ManagedSchemaTransformProvider.getRowConfig(config, JDBC_TEST_SCHEMA);
    assertEquals("jdbc:postgresql://host/db", row.getString("jdbc_url"));
    assertEquals("tbl", row.getString("location"));
    assertNull(row.getString("driver_jars"));
    assertNull(row.getString("driver_class_name"));
  }

  @Test
  public void testGetRowConfigAllowsAndStripsEmptyDeniedParams() {
    for (String jdbcIdentifier : MANAGED_JDBC_IDENTIFIERS) {
      ManagedConfig config =
          ManagedConfig.builder()
              .setTransformIdentifier(jdbcIdentifier)
              .setConfig(
                  "jdbc_url: jdbc:postgresql://host/db\n"
                      + "location: tbl\n"
                      + "driver_jars: ''\n"
                      + "driver_class_name: ''\n")
              .build();
      Row row = ManagedSchemaTransformProvider.getRowConfig(config, JDBC_TEST_SCHEMA);
      assertEquals("jdbc:postgresql://host/db", row.getString("jdbc_url"));
      assertEquals("tbl", row.getString("location"));
      assertNull(row.getString("driver_jars"));
      assertNull(row.getString("driver_class_name"));
    }
  }

  @Test
  public void testGetRowConfigAllowsIgnoredNonDeniedParams() {
    Schema kafkaSchema =
        Schema.builder()
            .addStringField("topic")
            .addNullableStringField("auto_offset_reset_config")
            .build();
    ManagedConfig kafkaConfig =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:kafka_read:v1")
            .setConfig("topic: my_topic\nauto_offset_reset_config: earliest\n")
            .build();
    Row kafkaRow = ManagedSchemaTransformProvider.getRowConfig(kafkaConfig, kafkaSchema);
    assertEquals("earliest", kafkaRow.getString("auto_offset_reset_config"));

    Schema bqSchema =
        Schema.builder()
            .addStringField("table")
            .addNullableBooleanField("use_at_least_once_semantics")
            .build();
    ManagedConfig bqConfig =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:bigquery_write:v1")
            .setConfig("table: p:d.t\nuse_at_least_once_semantics: true\n")
            .build();
    Row bqRow = ManagedSchemaTransformProvider.getRowConfig(bqConfig, bqSchema);
    assertEquals(Boolean.TRUE, bqRow.getBoolean("use_at_least_once_semantics"));
  }
}
