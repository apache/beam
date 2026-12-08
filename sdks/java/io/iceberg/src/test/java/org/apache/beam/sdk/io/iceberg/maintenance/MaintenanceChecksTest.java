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

import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Map;
import org.apache.beam.sdk.io.iceberg.TestDataWarehouse;
import org.apache.beam.sdk.io.iceberg.TestFixtures;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ValidationException;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class MaintenanceChecksTest {

  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule public TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  private Table createTable(String name, Map<String, String> properties) {
    return warehouse.createTable(
        TableIdentifier.of("default", name), TestFixtures.SCHEMA, null, properties);
  }

  private Table createTable(String name, int formatVersion) {
    return createTable(
        name, ImmutableMap.of(TableProperties.FORMAT_VERSION, Integer.toString(formatVersion)));
  }

  @Test
  public void testGcEnabledByDefault() {
    MaintenanceChecks.checkGcEnabled(createTable("gc_default", 2), "expire snapshots");
  }

  @Test
  public void testGcExplicitlyEnabled() {
    MaintenanceChecks.checkGcEnabled(
        createTable("gc_enabled", ImmutableMap.of(TableProperties.GC_ENABLED, "true")),
        "expire snapshots");
  }

  @Test
  public void testRejectsGcDisabled() {
    Table table = createTable("gc_disabled", ImmutableMap.of(TableProperties.GC_ENABLED, "false"));
    ValidationException e =
        assertThrows(
            ValidationException.class,
            () -> MaintenanceChecks.checkGcEnabled(table, "expire snapshots"));
    assertTrue(e.getMessage().startsWith("Cannot expire snapshots for table "));
    assertTrue(e.getMessage().contains("gc_disabled"));
    assertTrue(e.getMessage().contains("GC is disabled (deleting files may corrupt other tables)"));
  }

  @Test
  public void testSupportsFormatVersionsUpToThree() {
    for (int version = 1; version <= 3; version++) {
      MaintenanceChecks.checkFormatVersionSupported(
          createTable("format_v" + version, version), "expire snapshots");
    }
  }

  @Test
  public void testRejectsFormatVersionFour() {
    Table table = createTable("format_v4", 4);
    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> MaintenanceChecks.checkFormatVersionSupported(table, "delete orphan files"));
    assertTrue(e.getMessage().startsWith("Cannot delete orphan files for table "));
    assertTrue(e.getMessage().contains("format version 4 is not supported"));
    assertTrue(
        e.getMessage()
            .contains(
                "highest supported format version is "
                    + MaintenanceChecks.MAX_SUPPORTED_FORMAT_VERSION));
  }
}
