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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.beam.sdk.util.TestSecretRegistrar;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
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
  public void testRestoreUsesThePropertiesTheCatalogWasBuiltWith() throws Exception {
    String secret = "restore-built-" + System.nanoTime();
    String placeholder = "${type:CountingTestSecret;secret:" + secret + "}";
    IcebergCatalogConfig config = hadoopCatalogConfig(placeholder);
    // The catalog is built with the catalog properties as they are, so its FileIO has the
    // placeholder, not the secret.
    assertEquals(placeholder, fileIoProperty(config, "custom.token"));

    // A value that the catalog wasn't built with is kept, and no secret is fetched to compare.
    String fileIoJson = fileIoJson(ImmutableMap.of("custom.token", secret));
    assertEquals(fileIoJson, config.restoreSecretPlaceholdersInFileIoJson(fileIoJson));
    assertEquals(0, TestSecretRegistrar.fetches(secret));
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
