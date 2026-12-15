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
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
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
    assertEquals(
        "Bearer ${type:TestSecret;secret:tok}",
        config.getCatalogProperties().get("header.Authorization"));
    assertEquals(ImmutableMap.of(), configWithoutProperties().getResolvedCatalogProperties());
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
            .build();

    config.createTable("db.secret_table", Schema.builder().addInt64Field("id").build(), null, null);

    Table table = config.catalog().loadTable(TableIdentifier.of("db", "secret_table"));
    assertTrue(table.location(), table.location().startsWith(warehouse));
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
    // A deserialized copy is equal, so it uses the same cached values.
    IcebergCatalogConfig copy = SerializableUtils.clone(config);
    assertEquals(secret, copy.getHadoopConfiguration().get("fs.s3a.secret.key"));

    // Once for the catalog properties and once for the Hadoop configuration properties.
    assertEquals(2, IcebergTestSecretRegistrar.fetches(secret));
  }

  @Test
  public void testSecretValuesAreNotSerializedOrPrinted() throws Exception {
    IcebergCatalogConfig config =
        IcebergCatalogConfig.builder()
            .setCatalogName("test_catalog")
            .setCatalogProperties(
                ImmutableMap.of(
                    "uri", "https://catalog.example.com",
                    "token", "${type:UpperCaseTestSecret;secret:resolved-token}",
                    "credential", "plaintext-credential"))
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

    String string = config.toString();
    assertFalse(string, string.contains("RESOLVED-TOKEN"));
    assertFalse(string, string.contains("RESOLVED-KEY"));
    assertFalse(string, string.contains("plaintext-credential"));
    assertTrue(string, string.contains("https://catalog.example.com"));
    assertTrue(string, string.contains("token=<redacted>"));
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
  }

  private static IcebergCatalogConfig configWithoutProperties() {
    return IcebergCatalogConfig.builder().setCatalogName("test_catalog").build();
  }
}
