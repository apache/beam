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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.util.TestSecretRegistrar;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileIOParser;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class IcebergCatalogConfigTest {

  @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testGetHadoopConfigurationWhenPropertiesNull() {
    IcebergCatalogConfig config =
        IcebergCatalogConfig.builder().setCatalogName("test_catalog").build();

    Configuration hadoopConf = config.getHadoopConfiguration();
    assertNotNull(hadoopConf);
    assertNull(hadoopConf.get("non.existent.key"));
  }

  @Test
  public void testGetHadoopConfigurationPopulatesProperties() {
    IcebergCatalogConfig config =
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setConfigProperties(
                ImmutableMap.of(
                    "fs.defaultFS", "file:///test/path",
                    "custom.hadoop.key", "custom-hadoop-val"))
            .build();

    Configuration hadoopConf = config.getHadoopConfiguration();
    assertNotNull(hadoopConf);
    assertEquals("file:///test/path", hadoopConf.get("fs.defaultFS"));
    assertEquals("custom-hadoop-val", hadoopConf.get("custom.hadoop.key"));
  }

  @Test
  public void testGetResolvedCatalogProperties() {
    IcebergCatalogConfig config =
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setCatalogProperties(
                ImmutableMap.of(
                    "uri", "https://catalog.example.com",
                    "header.Authorization", "Bearer ${type:TestSecret;secret:tok}"))
            .build();

    assertEquals(
        ImmutableMap.of("uri", "https://catalog.example.com", "header.Authorization", "Bearer tok"),
        config.getResolvedCatalogProperties());
    // The config keeps the placeholder.
    assertEquals(
        "Bearer ${type:TestSecret;secret:tok}",
        config.getCatalogProperties().get("header.Authorization"));
    // Without catalog properties, the resolved properties are empty.
    assertEquals(
        ImmutableMap.of(),
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .build()
            .getResolvedCatalogProperties());
    assertEquals(
        ImmutableMap.of(),
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setCatalogProperties(ImmutableMap.of())
            .build()
            .getResolvedCatalogProperties());
  }

  @Test
  public void testGetHadoopConfigurationResolvesSecretPlaceholders() {
    IcebergCatalogConfig config =
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setConfigProperties(
                ImmutableMap.of(
                    "fs.s3a.secret.key", "${type:TestSecret;secret:hadoop-secret}",
                    "custom.home", "${env.HOME}/dir"))
            .build();

    Configuration hadoopConf = config.getHadoopConfiguration();
    assertEquals("hadoop-secret", hadoopConf.get("fs.s3a.secret.key"));
    // Other ${...} are left for Hadoop's own variable expansion.
    assertEquals("${env.HOME}/dir", hadoopConf.getRaw("custom.home"));
    // The config itself keeps the placeholder.
    assertEquals(
        "${type:TestSecret;secret:hadoop-secret}",
        config.getConfigProperties().get("fs.s3a.secret.key"));
  }

  @Test
  public void testCatalogUsesResolvedProperties() throws Exception {
    String warehouse = "file:" + temporaryFolder.newFolder().getAbsolutePath();
    IcebergCatalogConfig config =
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setCatalogProperties(
                ImmutableMap.of(
                    CatalogUtil.ICEBERG_CATALOG_TYPE,
                    CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
                    CatalogProperties.WAREHOUSE_LOCATION,
                    "${type:TestSecret;secret:" + warehouse + "}"))
            .setConfigProperties(
                ImmutableMap.of("fs.s3a.secret.key", "${type:TestSecret;secret:catalog-key}"))
            .build();

    config.createTable("db.secret_table", Schema.builder().addInt64Field("id").build(), null, null);

    Table table = config.catalog().loadTable(TableIdentifier.of("db", "secret_table"));
    assertTrue(table.location(), table.location().startsWith(warehouse));
    // The catalog's Hadoop configuration has the resolved config properties.
    assertEquals(
        "catalog-key", ((HadoopCatalog) config.catalog()).getConf().get("fs.s3a.secret.key"));
  }

  @Test
  public void testCatalogCanModifyItsProperties() {
    IcebergCatalogConfig config =
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setCatalogProperties(
                ImmutableMap.of(
                    CatalogProperties.CATALOG_IMPL,
                    PropertyModifyingCatalog.class.getName(),
                    "token",
                    "${type:TestSecret;secret:modifiable-token}"))
            .build();

    // Some catalog implementations modify the properties they are initialized with.
    PropertyModifyingCatalog catalog = (PropertyModifyingCatalog) config.catalog();
    assertEquals("modifiable-token", catalog.initProperties.get("token"));
    assertEquals("true", catalog.initProperties.get(PropertyModifyingCatalog.ADDED_PROPERTY));
    // The config keeps its placeholders.
    assertEquals(
        "${type:TestSecret;secret:modifiable-token}", config.getCatalogProperties().get("token"));
  }

  /** A catalog that adds a property to the properties it is initialized with. */
  public static class PropertyModifyingCatalog extends InMemoryCatalog {
    static final String ADDED_PROPERTY = "added-by-catalog";
    Map<String, String> initProperties = ImmutableMap.of();

    @Override
    public void initialize(String name, Map<String, String> properties) {
      properties.put(ADDED_PROPERTY, "true");
      initProperties = properties;
      super.initialize(name, properties);
    }
  }

  @Test
  public void testSecretsAreFetchedOnce() {
    String secret = "fetch-once-" + System.nanoTime();
    IcebergCatalogConfig config =
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setCatalogProperties(
                ImmutableMap.of("token", "${type:CountingTestSecret;secret:" + secret + "}"))
            .setConfigProperties(
                ImmutableMap.of(
                    "fs.s3a.secret.key", "${type:CountingTestSecret;secret:" + secret + "}"))
            .build();

    for (int i = 0; i < 3; i++) {
      assertEquals(secret, config.getResolvedCatalogProperties().get("token"));
      assertEquals(secret, config.getHadoopConfiguration().get("fs.s3a.secret.key"));
    }
    // A deserialized copy shares the cached secrets.
    IcebergCatalogConfig copy = SerializableUtils.clone(config);
    assertEquals(secret, copy.getHadoopConfiguration().get("fs.s3a.secret.key"));

    // The catalog and Hadoop configuration properties use the same secret, which is fetched once.
    assertEquals(1, TestSecretRegistrar.fetches(secret));
  }

  @Test
  public void testSecretValuesAreNotSerializedOrPrinted() throws Exception {
    IcebergCatalogConfig config =
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setCatalogProperties(
                ImmutableMap.of(
                    "uri", "https://catalog.example.com",
                    "token", "${type:UpperCaseTestSecret;secret:resolved-token}"))
            .setConfigProperties(
                ImmutableMap.of(
                    "fs.s3a.secret.key", "${type:UpperCaseTestSecret;secret:resolved-key}"))
            .build();
    // Resolve the secrets, so they are cached.
    assertEquals("RESOLVED-TOKEN", config.getResolvedCatalogProperties().get("token"));
    assertEquals("RESOLVED-KEY", config.getHadoopConfiguration().get("fs.s3a.secret.key"));

    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(config);
    }
    String serialized = new String(bytes.toByteArray(), StandardCharsets.ISO_8859_1);
    assertTrue(serialized.contains("${type:UpperCaseTestSecret;secret:resolved-token}"));
    assertFalse(serialized.contains("RESOLVED-TOKEN"));
    assertFalse(serialized.contains("RESOLVED-KEY"));

    IcebergCatalogConfig copy = SerializableUtils.clone(config);
    assertEquals(config, copy);
    assertEquals(config.hashCode(), copy.hashCode());

    // toString() prints the placeholders, not the secret values.
    String string = config.toString();
    assertFalse(string, string.contains("RESOLVED-TOKEN"));
    assertFalse(string, string.contains("RESOLVED-KEY"));
    assertTrue(string, string.contains("https://catalog.example.com"));
  }

  @Test
  public void testInvalidSecretPlaceholderThrows() {
    IcebergCatalogConfig config =
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setCatalogProperties(ImmutableMap.of("token", "${type:UnknownSecretType;x:y}"))
            .build();

    assertThrows(IllegalArgumentException.class, config::getResolvedCatalogProperties);
    assertThrows(IllegalArgumentException.class, config::catalog);

    IcebergCatalogConfig hadoopConfig =
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setConfigProperties(
                ImmutableMap.of("fs.s3a.secret.key", "${type:UnknownSecretType;x:y}"))
            .build();

    assertThrows(IllegalArgumentException.class, hadoopConfig::getHadoopConfiguration);
    assertThrows(IllegalArgumentException.class, hadoopConfig::catalog);
  }

  @Test
  public void testRestoreUsesThePropertiesTheCatalogWasBuiltWith() throws Exception {
    String secret = "restore-built-" + System.nanoTime();
    String placeholder = "${type:CountingTestSecret;secret:" + secret + "}";
    IcebergCatalogConfig config = hadoopCatalogConfig(placeholder);
    // The catalog is built with the resolved properties, so its FileIO has the secret.
    assertEquals(secret, fileIoProperty(config, "custom.token"));

    // Evict the secret from the per-JVM secret cache (128 entries), e.g. as on a long-running
    // worker. Resolving it again would fetch it again, and could return a rotated value.
    String fillerPrefix = "restore-filler-" + System.nanoTime() + "-";
    for (int i = 0; i < 2000; i++) {
      CatalogSecrets.resolve(
          ImmutableMap.of("key", "${type:TestSecret;secret:" + fillerPrefix + i + "}"));
    }

    // The value the catalog was built with gets its placeholder back.
    String restored =
        config.restoreSecretPlaceholdersInFileIoJson(
            fileIoJson(ImmutableMap.of("custom.token", secret)));
    assertEquals(placeholder, FileIOParser.fromJson(restored).properties().get("custom.token"));
    // Other values, e.g. set by a REST catalog server, are kept.
    String otherJson = fileIoJson(ImmutableMap.of("custom.token", "server-value"));
    assertEquals(otherJson, config.restoreSecretPlaceholdersInFileIoJson(otherJson));
    // Restoring compared with the properties the catalog was built with: only building the catalog
    // fetched the secret.
    assertEquals(1, TestSecretRegistrar.fetches(secret));
    // The secret was evicted: resolving the catalog properties again fetches it again.
    assertEquals(secret, config.getResolvedCatalogProperties().get("custom.token"));
    assertEquals(2, TestSecretRegistrar.fetches(secret));
  }

  @Test
  public void testRestoreBeforeTheCatalogIsBuiltUsesResolvedProperties() throws Exception {
    String secret = "restore-unbuilt-" + System.nanoTime();
    String placeholder = "${type:CountingTestSecret;secret:" + secret + "}";
    IcebergCatalogConfig config = hadoopCatalogConfig(placeholder);

    String restored =
        config.restoreSecretPlaceholdersInFileIoJson(
            fileIoJson(ImmutableMap.of("custom.token", secret)));
    assertEquals(placeholder, FileIOParser.fromJson(restored).properties().get("custom.token"));
  }

  private IcebergCatalogConfig hadoopCatalogConfig(String token) throws Exception {
    return IcebergCatalogConfig.builder()
        .setCatalogName("test_catalog")
        .setCatalogProperties(
            ImmutableMap.of(
                CatalogUtil.ICEBERG_CATALOG_TYPE,
                CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP,
                CatalogProperties.WAREHOUSE_LOCATION,
                "file:" + temporaryFolder.newFolder().getAbsolutePath(),
                "custom.token",
                token))
        .build();
  }

  private static String fileIoProperty(IcebergCatalogConfig config, String name) {
    Table table =
        config
            .catalog()
            .createTable(
                TableIdentifier.of("default", "t" + System.nanoTime()), TestFixtures.SCHEMA);
    return table.io().properties().get(name);
  }

  private static String fileIoJson(Map<String, String> properties) {
    FileIO fileIO = new InMemoryFileIO();
    fileIO.initialize(properties);
    return FileIOParser.toJson(fileIO);
  }
}
