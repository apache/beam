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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import org.apache.beam.sdk.io.iceberg.AddFilesSchemaTransformProvider.Configuration;
import org.apache.beam.sdk.managed.Managed;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.transforms.providers.ErrorHandling;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.hamcrest.Matchers;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class AddFilesSchemaTransformProviderTest {
  @ClassRule public static final TemporaryFolder TEMPORARY_FOLDER = new TemporaryFolder();

  @Rule
  public transient TestDataWarehouse warehouse = new TestDataWarehouse(TEMPORARY_FOLDER, "default");

  @Rule public transient TestPipeline pipeline = TestPipeline.create();

  private static Configuration.Builder base() {
    return Configuration.builder()
        .setTable("default.t")
        .setCatalogProperties(ImmutableMap.of("type", "hadoop", "warehouse", "/tmp/w"));
  }

  @Test
  public void testNoEvolutionSettingsMeanEvolutionDisabled() {
    assertNull(base().build().getSchemaEvolution());
    assertNull(
        base().setSchemaEvolutionOptions(Collections.emptyList()).build().getSchemaEvolution());
  }

  @Test
  public void testOptionsParsedCaseInsensitively() {
    SchemaEvolutionConfig config =
        base()
            .setSchemaEvolutionOptions(
                Arrays.asList("allow_field_addition", " ALLOW_TYPE_PROMOTION "))
            .build()
            .getSchemaEvolution();
    assertNotNull(config);
    assertEquals(
        EnumSet.of(
            SchemaEvolutionOption.ALLOW_FIELD_ADDITION, SchemaEvolutionOption.ALLOW_TYPE_PROMOTION),
        config.getOptions());
    assertNull(config.getIncompatibleSchemaHandling());
  }

  @Test
  public void testPinsAndHandlingParsed() {
    SchemaEvolutionConfig config =
        base()
            .setSchemaEvolutionOptions(Arrays.asList("ALLOW_FIELD_RELAXATION"))
            .setRequiredColumns(Arrays.asList("id", "address.city"))
            .setIncompatibleSchemaHandling("route_to_errors")
            .setErrorHandling(ErrorHandling.builder().setOutput("errors").build())
            .build()
            .getSchemaEvolution();
    assertNotNull(config);
    assertTrue(config.isPinned("address.city"));
    assertEquals(
        SchemaEvolutionConfig.IncompatibleSchemaHandling.ROUTE_TO_ERRORS,
        config.getIncompatibleSchemaHandling());
  }

  @Test
  public void testUnverifiableFileHandlingParsedAndDefaultsToReject() {
    SchemaEvolutionConfig config =
        base()
            .setSchemaEvolutionOptions(Arrays.asList("ALLOW_FIELD_ADDITION"))
            .setUnverifiableFileHandling(" accept ")
            .build()
            .getSchemaEvolution();
    assertNotNull(config);
    assertEquals(
        SchemaEvolutionConfig.UnverifiableFileHandling.ACCEPT,
        config.getUnverifiableFileHandling());
    assertEquals(
        SchemaEvolutionConfig.UnverifiableFileHandling.REJECT,
        base()
            .setSchemaEvolutionOptions(Arrays.asList("ALLOW_FIELD_ADDITION"))
            .build()
            .getSchemaEvolution()
            .getUnverifiableFileHandling());
  }

  @Test
  public void testInvalidOptionListsValidValues() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                base()
                    .setSchemaEvolutionOptions(Arrays.asList("ALLOW_EVERYTHING"))
                    .build()
                    .getSchemaEvolution());
    assertTrue(e.getMessage(), e.getMessage().contains("ALLOW_FIELD_ADDITION"));
    assertTrue(e.getMessage(), e.getMessage().contains("ALLOW_EVERYTHING"));
  }

  @Test
  public void testInvalidHandlingValuesRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            base()
                .setSchemaEvolutionOptions(Arrays.asList("ALLOW_FIELD_ADDITION"))
                .setIncompatibleSchemaHandling("ignore")
                .build()
                .getSchemaEvolution());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            base()
                .setSchemaEvolutionOptions(Arrays.asList("ALLOW_FIELD_ADDITION"))
                .setUnverifiableFileHandling("trust")
                .build()
                .getSchemaEvolution());
  }

  @Test
  public void testDryRunParsed() {
    SchemaEvolutionConfig config =
        base()
            .setSchemaEvolutionOptions(Arrays.asList("ALLOW_FIELD_ADDITION"))
            .setDryRun(true)
            .build()
            .getSchemaEvolution();
    assertNotNull(config);
    assertTrue(config.getDryRun());
    assertThrows(
        IllegalArgumentException.class, () -> base().setDryRun(true).build().getSchemaEvolution());
  }

  @Test
  public void testRouteToErrorsWithoutErrorHandlingRejected() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                base()
                    .setSchemaEvolutionOptions(Arrays.asList("ALLOW_FIELD_ADDITION"))
                    .setIncompatibleSchemaHandling("ROUTE_TO_ERRORS")
                    .build()
                    .getSchemaEvolution());

    assertTrue(e.getMessage(), e.getMessage().contains("error_handling"));
  }

  /** The config's "needs options" rule, reported under the YAML key the user must set. */
  @Test
  public void testSettingsWithoutOptionsRejectedNamingTheOptionsKey() {
    IllegalArgumentException pins =
        assertThrows(
            IllegalArgumentException.class,
            () -> base().setRequiredColumns(Arrays.asList("id")).build().getSchemaEvolution());
    IllegalArgumentException unverifiable =
        assertThrows(
            IllegalArgumentException.class,
            () -> base().setUnverifiableFileHandling("ACCEPT").build().getSchemaEvolution());

    assertTrue(pins.getMessage(), pins.getMessage().contains("schema_evolution_options"));
    assertTrue(
        unverifiable.getMessage(), unverifiable.getMessage().contains("schema_evolution_options"));
  }

  @Test
  public void testAddFilesUsingManagedTransform() throws IOException {
    TableIdentifier tableId = TableIdentifier.of("default", "managed_add_files");
    DataFile file =
        warehouse.writeRecords("data.parquet", TestFixtures.SCHEMA, TestFixtures.FILE1SNAPSHOT1);

    PCollectionRowTuple output = managedAddFiles(tableId, file, null);
    PAssert.that(output.get("errors")).empty();
    pipeline.run().waitUntilFinish();

    Table table = warehouse.loadTable(tableId);
    List<Record> records = ImmutableList.copyOf(IcebergGenerics.read(table).build());
    assertThat(records, Matchers.containsInAnyOrder(TestFixtures.FILE1SNAPSHOT1.toArray()));
  }

  @Test
  public void testManagedAddFilesEmitsBranchSnapshot() throws IOException {
    TableIdentifier tableId = TableIdentifier.of("default", "managed_branch");
    Table table = warehouse.createTable(tableId, TestFixtures.SCHEMA);
    table.newFastAppend().commit();
    long mainId = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createBranch("audit", mainId).commit();
    DataFile file =
        warehouse.writeRecords("data.parquet", TestFixtures.SCHEMA, TestFixtures.FILE1SNAPSHOT1);

    PCollectionRowTuple output = managedAddFiles(tableId, file, "audit");
    PAssert.that(output.get("errors")).empty();
    PAssert.thatSingleton(output.get("snapshots"))
        .satisfies(
            row -> {
              assertEquals(Long.valueOf(mainId), row.getInt64("parent_id"));
              return null;
            });
    pipeline.run().waitUntilFinish();

    table.refresh();
    assertEquals(mainId, table.currentSnapshot().snapshotId());
    List<Record> records =
        ImmutableList.copyOf(
            IcebergGenerics.read(table).useSnapshot(table.snapshot("audit").snapshotId()).build());
    assertThat(records, Matchers.containsInAnyOrder(TestFixtures.FILE1SNAPSHOT1.toArray()));
  }

  private PCollectionRowTuple managedAddFiles(
      TableIdentifier tableId, DataFile file, @Nullable String branch) {
    ImmutableMap.Builder<String, Object> config =
        ImmutableMap.<String, Object>builder()
            .put("table", tableId.toString())
            .put(
                "catalog_properties",
                ImmutableMap.of("type", "hadoop", "warehouse", warehouse.location))
            .put("error_handling", ImmutableMap.of("output", "errors"));
    if (branch != null) {
      config.put("branch", branch);
    }
    Schema inputSchema = Schema.builder().addStringField("file").build();
    return pipeline
        .apply(Create.of(Row.withSchema(inputSchema).addValue(file.location()).build()))
        .setRowSchema(inputSchema)
        .apply(Managed.write(Managed.ICEBERG_ADD_FILES).withConfig(config.build()));
  }
}
