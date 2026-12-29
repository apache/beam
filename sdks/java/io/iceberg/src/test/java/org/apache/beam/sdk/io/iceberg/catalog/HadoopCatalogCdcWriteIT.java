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
package org.apache.beam.sdk.io.iceberg.catalog;

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.junit.Assert.assertEquals;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.io.iceberg.cdc.IcebergCdcMetadataColumns;
import org.apache.beam.sdk.managed.Managed;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.Test;

/**
 * {@link IcebergCdcWriteBaseIT} against a {@link HadoopCatalog}; mirrors {@link HadoopCatalogIT}.
 */
public class HadoopCatalogCdcWriteIT extends IcebergCdcWriteBaseIT {
  @Override
  public String type() {
    return "hadoop";
  }

  @Override
  public Catalog createCatalog() {
    Configuration catalogHadoopConf = new Configuration();
    catalogHadoopConf.set("fs.gs.project.id", OPTIONS.getProject());
    catalogHadoopConf.set("fs.gs.auth.type", "APPLICATION_DEFAULT");
    HadoopCatalog catalog = new HadoopCatalog();
    catalog.setConf(catalogHadoopConf);
    catalog.initialize(catalogName, ImmutableMap.of("warehouse", warehouse));
    return catalog;
  }

  @Override
  public Map<String, Object> managedIcebergConfig(String tableId) {
    return ImmutableMap.<String, Object>builder()
        .put("table", tableId)
        .put(
            "catalog_properties",
            ImmutableMap.<String, String>builder()
                .put("type", CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP)
                .put("warehouse", warehouse)
                .put("io-impl", ioImplFor(warehouse))
                .build())
        .build();
  }

  private Table createBranchedTable(TableIdentifier id) throws IOException {
    Table table = catalog.loadTable(id);
    table.newAppend().appendFile(writeDataFile(table, 1, "shared", "original")).commit();
    table.manageSnapshots().createBranch("audit").commit();
    table.newAppend().appendFile(writeDataFile(table, 2, "main", "only")).commit();
    return table;
  }

  private Map<String, Object> auditConfig(TableIdentifier id) {
    Map<String, Object> config = new HashMap<>(managedIcebergConfig(id.toString()));
    config.put("branch", "audit");
    return config;
  }

  @Test
  public void branchReadIncludesAppendsAndImportedFiles() throws IOException {
    TableIdentifier id = createCanonicalTable("append", 2);
    Table table = createBranchedTable(id);
    long main = checkStateNotNull(table.currentSnapshot()).snapshotId();
    Row appended = Row.withSchema(DATA_SCHEMA).addValues(3, "audit", "appended").build();
    p.apply(Create.of(appended).withRowSchema(DATA_SCHEMA))
        .apply(Managed.write(Managed.ICEBERG).withConfig(auditConfig(id)));
    p.run().waitUntilFinish();

    table.refresh();
    long parent = checkStateNotNull(table.snapshot("audit")).snapshotId();
    String path = writeDataFile(table, 4, "audit", "imported").location();
    Schema fileSchema = Schema.builder().addStringField("file").build();
    TestPipeline addFiles = restartPipeline();
    PCollection<Row> snapshots =
        addFiles
            .apply(
                Create.of(Row.withSchema(fileSchema).addValue(path).build())
                    .withRowSchema(fileSchema))
            .apply(Managed.write(Managed.ICEBERG_ADD_FILES).withConfig(auditConfig(id)))
            .get("snapshots");
    PAssert.thatSingleton(snapshots)
        .satisfies(
            snapshot -> {
              assertEquals(Long.valueOf(parent), snapshot.getInt64("parent_id"));
              return null;
            });
    addFiles.run().waitUntilFinish();

    TestPipeline read = restartPipeline();
    PCollection<Row> rows =
        read.apply(Managed.read(Managed.ICEBERG).withConfig(auditConfig(id)))
            .getSinglePCollection();
    PAssert.that(rows)
        .containsInAnyOrder(
            Row.withSchema(DATA_SCHEMA).addValues(1, "shared", "original").build(),
            appended,
            Row.withSchema(DATA_SCHEMA).addValues(4, "audit", "imported").build());
    read.run().waitUntilFinish();
    table.refresh();
    assertEquals(main, checkStateNotNull(table.currentSnapshot()).snapshotId());
  }

  @Test
  public void branchCdcRoundTripIncludesOnlyTheSelectedHistory() throws IOException {
    TableIdentifier id = createCanonicalTable("cdc", 2);
    Table table = createBranchedTable(id);
    long main = checkStateNotNull(table.currentSnapshot()).snapshotId();
    Map<String, Object> writeConfig = auditConfig(id);
    writeConfig.put("mode", "merge-on-read");
    writeConfig.put("change_type_column", "op");
    writeConfig.put("sequence_number_column", "seq");
    Schema input =
        Schema.builder()
            .addFields(DATA_SCHEMA.getFields())
            .addStringField("op")
            .addInt64Field("seq")
            .build();
    p.apply(
            Create.of(
                    Row.withSchema(input)
                        .addValues(1, "shared", "original", "UPDATE_BEFORE", 1L)
                        .build(),
                    Row.withSchema(input)
                        .addValues(1, "shared", "updated", "UPDATE_AFTER", 1L)
                        .build())
                .withRowSchema(input))
        .apply(Managed.write(Managed.ICEBERG).withConfig(writeConfig));
    p.run().waitUntilFinish();

    Map<String, Object> readConfig = auditConfig(id);
    readConfig.put(
        "include_metadata_columns", ImmutableList.of(IcebergCdcMetadataColumns.CHANGE_TYPE));
    TestPipeline read = restartPipeline();
    PCollection<Row> changes =
        read.apply(Managed.read(Managed.ICEBERG_CDC).withConfig(readConfig)).getSinglePCollection();
    Schema output = changes.getSchema();
    PAssert.that(changes)
        .containsInAnyOrder(
            Row.withSchema(output).addValues(1, "shared", "original", "INSERT").build(),
            Row.withSchema(output).addValues(1, "shared", "original", "UPDATE_BEFORE").build(),
            Row.withSchema(output).addValues(1, "shared", "updated", "UPDATE_AFTER").build());
    read.run().waitUntilFinish();
    table.refresh();
    assertEquals(main, checkStateNotNull(table.currentSnapshot()).snapshotId());
  }
}
