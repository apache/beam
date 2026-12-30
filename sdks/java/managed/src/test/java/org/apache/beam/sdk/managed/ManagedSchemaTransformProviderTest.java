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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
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
import org.apache.beam.sdk.managed.testing.TestSchemaTransformProvider;
import org.apache.beam.sdk.schemas.Schema;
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

  @Test
  public void testRejectUnknownTopLevelFieldFromYamlString() {
    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier(TestSchemaTransformProvider.IDENTIFIER)
            .setConfig("extra_string: abc\nextra_integer: 123\nunknown_field: xyz\ntypo: 1")
            .build();

    IllegalArgumentException err =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ManagedSchemaTransformProvider.getRowConfig(
                    config, TestSchemaTransformProvider.SCHEMA));
    assertTrue(err.getMessage(), err.getMessage().contains(TestSchemaTransformProvider.IDENTIFIER));
    assertTrue(err.getMessage(), err.getMessage().contains("[typo, unknown_field]"));

    IllegalArgumentException fromErr =
        assertThrows(
            IllegalArgumentException.class,
            () -> new ManagedSchemaTransformProvider(null).from(config));
    assertTrue(fromErr.getMessage(), fromErr.getMessage().contains("[typo, unknown_field]"));
  }

  @Test
  public void testRejectUnknownTopLevelFieldFromConfigUrl() throws IOException {
    Path yamlFile = tempFolder.newFile("bad_config.yaml").toPath();
    Files.write(
        yamlFile,
        "extra_string: abc\nextra_integer: 123\nunknown_field: xyz\n"
            .getBytes(StandardCharsets.UTF_8));

    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier(TestSchemaTransformProvider.IDENTIFIER)
            .setConfigUrl(yamlFile.toAbsolutePath().toString())
            .build();

    IllegalArgumentException err =
        assertThrows(
            IllegalArgumentException.class,
            () -> new ManagedSchemaTransformProvider(null).from(config));
    assertTrue(err.getMessage(), err.getMessage().contains("unknown_field"));
  }

  @Test
  public void testRejectUnknownFieldWithNullValue() {
    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier(TestSchemaTransformProvider.IDENTIFIER)
            .setConfig("extra_string: abc\nextra_integer: 123\nunknown_null: null\n")
            .build();

    IllegalArgumentException err =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ManagedSchemaTransformProvider.getRowConfig(
                    config, TestSchemaTransformProvider.SCHEMA));
    assertTrue(err.getMessage(), err.getMessage().contains("unknown_null"));
  }

  @Test
  public void testRejectUnknownNestedRowField() {
    Schema errorHandlingSchema = Schema.builder().addStringField("output").build();
    Schema schema =
        Schema.builder()
            .addStringField("table")
            .addNullableRowField("error_handling", errorHandlingSchema)
            .build();

    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:iceberg_write:v1")
            .setConfig("table: db.tbl\nerror_handling:\n  output: errors\n  bad_nested: 1\n")
            .build();

    IllegalArgumentException err =
        assertThrows(
            IllegalArgumentException.class,
            () -> ManagedSchemaTransformProvider.getRowConfig(config, schema));
    assertTrue(err.getMessage(), err.getMessage().contains("error_handling.bad_nested"));
  }

  @Test
  public void testRejectUnknownFieldInCollectionAndMapOfRows() {
    Schema itemSchema = Schema.builder().addStringField("name").build();
    Schema schema =
        Schema.builder()
            .addNullableArrayField("items", Schema.FieldType.row(itemSchema))
            .addNullableMapField(
                "named_items", Schema.FieldType.STRING, Schema.FieldType.row(itemSchema))
            .build();

    ManagedConfig listConfig =
        ManagedConfig.builder()
            .setTransformIdentifier("test:transform")
            .setConfig("items:\n  - name: ok\n  - name: also_ok\n    bad_item_key: true\n")
            .build();
    IllegalArgumentException listErr =
        assertThrows(
            IllegalArgumentException.class,
            () -> ManagedSchemaTransformProvider.getRowConfig(listConfig, schema));
    assertTrue(listErr.getMessage(), listErr.getMessage().contains("items[1].bad_item_key"));

    ManagedConfig mapConfig =
        ManagedConfig.builder()
            .setTransformIdentifier("test:transform")
            .setConfig("named_items:\n  k1:\n    name: ok\n    bad_map_val_key: 1\n")
            .build();
    IllegalArgumentException mapErr =
        assertThrows(
            IllegalArgumentException.class,
            () -> ManagedSchemaTransformProvider.getRowConfig(mapConfig, schema));
    assertTrue(
        mapErr.getMessage(), mapErr.getMessage().contains("named_items[k1].bad_map_val_key"));
  }

  @Test
  public void testRejectNonStringYamlKey() {
    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier(TestSchemaTransformProvider.IDENTIFIER)
            .setConfig("extra_string: abc\nextra_integer: 123\n123: bad\n")
            .build();

    IllegalArgumentException err =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                ManagedSchemaTransformProvider.getRowConfig(
                    config, TestSchemaTransformProvider.SCHEMA));
    assertTrue(err.getMessage(), err.getMessage().contains("123"));
  }

  @Test
  public void testAllowSupportedAliasesAndRejectUnknownFieldWithAliases() {
    Schema bqReadSchema =
        Schema.builder()
            .addNullableStringField("table_spec")
            .addNullableArrayField("selected_fields", Schema.FieldType.STRING)
            .build();

    ManagedConfig validAliasConfig =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:bigquery_storage_read:v1")
            .setConfig("table: project:dataset.table\nfields:\n  - col1\n  - col2\n")
            .build();
    Row row = ManagedSchemaTransformProvider.getRowConfig(validAliasConfig, bqReadSchema);
    assertEquals("project:dataset.table", row.getString("table_spec"));
    assertEquals(
        ImmutableList.of("col1", "col2"),
        ImmutableList.copyOf(row.<String>getArray("selected_fields")));

    ManagedConfig bothNames =
        ManagedConfig.builder()
            .setTransformIdentifier(validAliasConfig.getTransformIdentifier())
            .setConfig("table: first\ntable_spec: second\n")
            .build();
    assertEquals(
        "second",
        ManagedSchemaTransformProvider.getRowConfig(bothNames, bqReadSchema)
            .getString("table_spec"));

    ManagedConfig badAliasConfig =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:bigquery_storage_read:v1")
            .setConfig("table: project:dataset.table\ntabl: typo\n123: bad\n")
            .build();
    IllegalArgumentException err =
        assertThrows(
            IllegalArgumentException.class,
            () -> ManagedSchemaTransformProvider.getRowConfig(badAliasConfig, bqReadSchema));
    assertTrue(err.getMessage(), err.getMessage().contains("[123, tabl]"));
  }

  @Test
  public void testAllowArbitraryPropertyMaps() {
    Schema schema =
        Schema.builder()
            .addStringField("table")
            .addNullableMapField(
                "catalog_properties", Schema.FieldType.STRING, Schema.FieldType.STRING)
            .addNullableMapField(
                "table_properties", Schema.FieldType.STRING, Schema.FieldType.STRING)
            .build();

    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:iceberg_write:v1")
            .setConfig(
                "table: db.tbl\n"
                    + "catalog_properties:\n"
                    + "  type: rest\n"
                    + "  catalog-impl: org.example.Catalog\n"
                    + "  rest.auth.type: google\n"
                    + "table_properties:\n"
                    + "  write.format.default: parquet\n")
            .build();

    Row row = ManagedSchemaTransformProvider.getRowConfig(config, schema);
    assertEquals("db.tbl", row.getString("table"));
    assertEquals(
        ImmutableMap.of(
            "type", "rest",
            "catalog-impl", "org.example.Catalog",
            "rest.auth.type", "google"),
        row.getMap("catalog_properties"));
    assertEquals(
        ImmutableMap.of("write.format.default", "parquet"), row.getMap("table_properties"));
  }

  @Test
  public void testAllowNestedYamlMapForStringField() {
    Schema schema =
        Schema.builder().addStringField("topic").addNullableStringField("schema").build();

    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:kafka_read:v1")
            .setConfig(
                "topic: my_topic\n"
                    + "schema:\n"
                    + "  type: object\n"
                    + "  properties:\n"
                    + "    value:\n"
                    + "      type: string\n")
            .build();

    Row row = ManagedSchemaTransformProvider.getRowConfig(config, schema);
    assertEquals("my_topic", row.getString("topic"));
    assertEquals(
        "{\"type\":\"object\",\"properties\":{\"value\":{\"type\":\"string\"}}}",
        row.getString("schema"));
  }

  @Test
  public void testAllowOptionalNullValues() {
    Schema errorHandlingSchema = Schema.builder().addStringField("output").build();
    Schema schema =
        Schema.builder()
            .addStringField("table")
            .addNullableStringField("catalog_name")
            .addNullableArrayField("keep", Schema.FieldType.STRING)
            .addNullableMapField(
                "catalog_properties", Schema.FieldType.STRING, Schema.FieldType.STRING)
            .addNullableRowField("error_handling", errorHandlingSchema)
            .build();

    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:iceberg_write:v1")
            .setConfig(
                "table: db.tbl\n"
                    + "catalog_name: null\n"
                    + "keep: null\n"
                    + "catalog_properties: null\n"
                    + "error_handling: null\n")
            .build();

    Row row = ManagedSchemaTransformProvider.getRowConfig(config, schema);
    assertEquals("db.tbl", row.getString("table"));
    assertNull(row.getString("catalog_name"));
    assertNull(row.getArray("keep"));
    assertNull(row.getMap("catalog_properties"));
    assertNull(row.getRow("error_handling"));
  }

  @Test
  public void testRejectUnknownFieldAlongsideDeniedJdbcParams() {
    ManagedConfig config =
        ManagedConfig.builder()
            .setTransformIdentifier("beam:schematransform:org.apache.beam:postgres_read:v1")
            .setConfig(
                "jdbc_url: jdbc:postgresql://host/db\n"
                    + "location: tbl\n"
                    + "driver_jars: gs://my-bucket/custom-driver.jar\n"
                    + "unknown_jdbc_param: bad\n")
            .build();

    IllegalArgumentException err =
        assertThrows(
            IllegalArgumentException.class,
            () -> ManagedSchemaTransformProvider.getRowConfig(config, JDBC_TEST_SCHEMA));
    assertTrue(err.getMessage(), err.getMessage().contains("unknown_jdbc_param"));
  }
}
