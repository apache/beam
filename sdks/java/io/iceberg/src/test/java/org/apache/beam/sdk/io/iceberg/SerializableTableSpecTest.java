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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.util.TestSecretRegistrar;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptedKey;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.hadoop.HadoopConfigurable;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileIOParser;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.types.Types;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class SerializableTableSpecTest {

  @Rule public TemporaryFolder tempFolder = new TemporaryFolder();

  private Catalog catalog;
  private String warehouseLocation;

  private static final Schema COMPLEX_SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()),
          optional(2, "name", Types.StringType.get()),
          optional(3, "timestamp_val", Types.TimestampType.withZone()),
          optional(4, "amount", Types.DecimalType.of(10, 2)),
          optional(
              5,
              "nested_struct",
              Types.StructType.of(
                  required(6, "nested_id", Types.IntegerType.get()),
                  optional(7, "nested_desc", Types.StringType.get()))),
          optional(8, "string_list", Types.ListType.ofOptional(9, Types.StringType.get())),
          optional(
              10,
              "str_int_map",
              Types.MapType.ofOptional(11, 12, Types.StringType.get(), Types.IntegerType.get())));

  @Before
  public void setUp() throws Exception {
    warehouseLocation = "file:" + tempFolder.newFolder().getAbsolutePath();
    catalog =
        CatalogUtil.loadCatalog(
            CatalogUtil.ICEBERG_CATALOG_HADOOP,
            "hadoop",
            ImmutableMap.of(CatalogProperties.WAREHOUSE_LOCATION, warehouseLocation),
            new Configuration());
  }

  @Test
  public void testFromTableThrowsWhenNotImplementingHasTableOperations() {
    Table mockTable = mock(Table.class);
    when(mockTable.name()).thenReturn("mock_table");
    assertThrows(
        IllegalArgumentException.class,
        () -> TestFixtures.tableSpec(TableIdentifier.of("default", "mock"), mockTable));
  }

  @Test
  public void testFromTableAndGettersUnpartitioned() {
    TableIdentifier tableId = TableIdentifier.of("default", "unpartitioned_table");
    Table table = catalog.createTable(tableId, TestFixtures.SCHEMA);

    SerializableTableSpec spec = TestFixtures.tableSpec(tableId, table);

    assertEquals(IcebergUtils.tableIdentifierToString(tableId), spec.getTableIdentifierString());
    assertEquals(table.name(), spec.getName());
    assertEquals(table.location(), spec.getLocation());
    assertEquals(table.schema().schemaId(), spec.getSchemaId());
    assertEquals(table.spec().specId(), spec.getSpecId());
    assertEquals(table.sortOrder().orderId(), spec.getOrderId());
    assertEquals(table.schema().asStruct(), spec.getSchema().asStruct());
    assertEquals(table.schemas().size(), spec.getSchemas().size());
    assertEquals(table.spec(), spec.getPartitionSpec());
    assertEquals(table.specs().size(), spec.getPartitionSpecs().size());
    assertTrue(spec.getPartitionSpec().isUnpartitioned());
    assertEquals(table.sortOrder(), spec.getSortOrder());
    assertEquals(table.sortOrders().size(), spec.getSortOrders().size());
    assertEquals(tableId, spec.getTableIdentifier());
    assertNotNull(spec.getFileIO());
    assertEquals(table.io().getClass().getName(), spec.getFileIO().getClass().getName());
    assertNotNull(spec.getEncryptedKeyJsons());
    assertNotNull(spec.getEncryptedKeys());
    assertTrue(spec.getEncryptedKeys().isEmpty());
    assertEquals(
        ((HasTableOperations) table).operations().current().lastUpdatedMillis(),
        spec.getLastUpdatedMillis());
    assertTrue(spec.getLastUpdatedMillis() > 0);
  }

  @Test
  public void testFromTableAndGettersPartitionedWithSortOrder() {
    TableIdentifier tableId = TableIdentifier.of("default", "partitioned_table");
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(COMPLEX_SCHEMA).day("timestamp_val").identity("name").build();
    SortOrder sortOrder =
        SortOrder.builderFor(COMPLEX_SCHEMA)
            .sortBy("id", SortDirection.ASC, NullOrder.NULLS_FIRST)
            .sortBy("name", SortDirection.DESC, NullOrder.NULLS_LAST)
            .build();
    Map<String, String> properties =
        ImmutableMap.of("write.format.default", "parquet", "custom.property", "test-val");

    Table table =
        catalog
            .buildTable(tableId, COMPLEX_SCHEMA)
            .withPartitionSpec(partitionSpec)
            .withSortOrder(sortOrder)
            .withProperties(properties)
            .create();

    SerializableTableSpec spec = TestFixtures.tableSpec(table);

    assertEquals(table.name(), spec.getTableIdentifierString());
    assertEquals(table.name(), spec.getName());
    assertEquals(table.location(), spec.getLocation());
    assertEquals(table.schema().schemaId(), spec.getSchemaId());
    assertEquals(partitionSpec.specId(), spec.getSpecId());
    assertEquals(sortOrder.orderId(), spec.getOrderId());
    assertEquals(table.schema().asStruct(), spec.getSchema().asStruct());
    assertEquals(table.schemas().keySet(), spec.getSchemas().keySet());
    assertEquals(partitionSpec, spec.getPartitionSpec());
    assertEquals(table.specs().keySet(), spec.getPartitionSpecs().keySet());
    assertEquals(sortOrder, spec.getSortOrder());
    assertEquals(table.sortOrders().keySet(), spec.getSortOrders().keySet());
    assertEquals(
        properties.get("write.format.default"), spec.getProperties().get("write.format.default"));
    assertEquals(properties.get("custom.property"), spec.getProperties().get("custom.property"));
    assertNotNull(spec.getFileIO());
    assertNotNull(spec.getEncryptedKeys());
  }

  @Test
  public void testDottedNestedNamespaceIdentifier() {
    TableIdentifier tableId = TableIdentifier.of("my", "nested", "catalog", "deep_table");
    Table table = catalog.createTable(tableId, TestFixtures.SCHEMA);

    SerializableTableSpec spec = TestFixtures.tableSpec(tableId, table);

    assertEquals("my.nested.catalog.deep_table", spec.getTableIdentifierString());
    assertEquals(tableId, spec.getTableIdentifier());
  }

  @Test
  public void testBuilderAndToBuilderWithEmptyProperties() {
    TableIdentifier tableId = TableIdentifier.of("default", "empty_prop_table");
    Table table = catalog.createTable(tableId, TestFixtures.SCHEMA);

    SerializableTableSpec spec =
        TestFixtures.tableSpec(tableId, table).toBuilder()
            .setProperties(Collections.emptyMap())
            .build();

    assertTrue(spec.getProperties().isEmpty());
    assertEquals(tableId, spec.getTableIdentifier());
    assertNotNull(spec.getFileIO());
  }

  @Test
  public void testJavaSerializationRoundtrip() throws Exception {
    TableIdentifier tableId = TableIdentifier.of("default", "ser_table");
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(COMPLEX_SCHEMA).bucket("name", 16).build();
    Table table =
        catalog.buildTable(tableId, COMPLEX_SCHEMA).withPartitionSpec(partitionSpec).create();

    SerializableTableSpec original = TestFixtures.tableSpec(tableId, table);

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(original);
    }

    SerializableTableSpec deserialized;
    try (ObjectInputStream ois =
        new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
      deserialized = (SerializableTableSpec) ois.readObject();
    }

    assertNotNull(deserialized);
    assertEquals(original, deserialized);
    assertEquals(original.getTableIdentifierString(), deserialized.getTableIdentifierString());
    assertEquals(original.getSchemaId(), deserialized.getSchemaId());
    assertEquals(original.getSpecId(), deserialized.getSpecId());
    assertEquals(original.getOrderId(), deserialized.getOrderId());
    assertEquals(original.getSchema().asStruct(), deserialized.getSchema().asStruct());
    assertEquals(original.getSchemas().keySet(), deserialized.getSchemas().keySet());
    assertEquals(original.getPartitionSpec(), deserialized.getPartitionSpec());
    assertEquals(original.getPartitionSpecs().keySet(), deserialized.getPartitionSpecs().keySet());
    assertEquals(original.getSortOrder(), deserialized.getSortOrder());
    assertEquals(original.getSortOrders().keySet(), deserialized.getSortOrders().keySet());
    assertEquals(original.getEncryptedKeyJsons(), deserialized.getEncryptedKeyJsons());
    assertEquals(original.getEncryptedKeys(), deserialized.getEncryptedKeys());
    assertNotNull(deserialized.getFileIO());
  }

  @Test
  public void testBeamSchemaCoderRoundtrip() throws Exception {
    // HadoopFileIO can't hold storage credentials. ResolvingFileIO can, like the GCS and S3
    // FileIOs that a REST catalog vends them to.
    Catalog resolvingCatalog =
        CatalogUtil.loadCatalog(
            CatalogUtil.ICEBERG_CATALOG_HADOOP,
            "hadoop",
            ImmutableMap.of(
                CatalogProperties.WAREHOUSE_LOCATION,
                warehouseLocation,
                CatalogProperties.FILE_IO_IMPL,
                ResolvingFileIO.class.getName()),
            new Configuration());
    TableIdentifier tableId = TableIdentifier.of("default", "coder_table");
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(COMPLEX_SCHEMA).hour("timestamp_val").build();
    SortOrder sortOrder =
        SortOrder.builderFor(COMPLEX_SCHEMA)
            .sortBy("id", SortDirection.DESC, NullOrder.NULLS_LAST)
            .build();
    Table table =
        resolvingCatalog
            .buildTable(tableId, COMPLEX_SCHEMA)
            .withPartitionSpec(partitionSpec)
            .withSortOrder(sortOrder)
            .withProperties(ImmutableMap.of("k1", "v1"))
            .create();
    List<StorageCredential> credentials =
        ImmutableList.of(
            StorageCredential.create(
                "gs://bucket/coder_table", ImmutableMap.of("gcs.oauth2.token", "vended-token")));
    ((SupportsStorageCredentials) table.io()).setCredentials(credentials);

    SerializableTableSpec original = TestFixtures.tableSpec(tableId, table);
    // An encrypted table's FileIO wraps the one that has the properties and the credentials
    FileIO encrypting = EncryptingFileIO.combine(table.io(), PlaintextEncryptionManager.instance());
    assertEquals(original, original.toBuilder().setFileIO(encrypting).build());
    SchemaCoder<SerializableTableSpec> coder = SerializableTableSpec.getCoder();

    SerializableTableSpec decoded = CoderUtils.clone(coder, original);

    assertNotNull(decoded);
    assertEquals(original, decoded);
    assertEquals(original.getTableIdentifierString(), decoded.getTableIdentifierString());
    assertEquals(original.getName(), decoded.getName());
    assertEquals(original.getLocation(), decoded.getLocation());
    assertEquals(original.getSchemaId(), decoded.getSchemaId());
    assertEquals(original.getSchemasJson(), decoded.getSchemasJson());
    assertEquals(original.getSpecId(), decoded.getSpecId());
    assertEquals(original.getPartitionSpecsJson(), decoded.getPartitionSpecsJson());
    assertEquals(original.getOrderId(), decoded.getOrderId());
    assertEquals(original.getSortOrdersJson(), decoded.getSortOrdersJson());
    assertEquals(original.getSchema().asStruct(), decoded.getSchema().asStruct());
    assertEquals(original.getPartitionSpec(), decoded.getPartitionSpec());
    assertEquals(original.getSortOrder(), decoded.getSortOrder());
    assertEquals(original.getProperties(), decoded.getProperties());
    assertEquals(original.getFileIoJson(), decoded.getFileIoJson());
    assertEquals(original.getEncryptedKeyJsons(), decoded.getEncryptedKeyJsons());
    assertEquals(original.getLastUpdatedMillis(), decoded.getLastUpdatedMillis());
    assertEquals(credentials, ((SupportsStorageCredentials) decoded.getFileIO()).credentials());
    // Each side input update decodes new copies, which reuse the FileIO
    assertSame(decoded.getFileIO(), CoderUtils.clone(coder, original).getFileIO());

    // A copy with newly vended credentials gets its own FileIO, which holds them
    List<StorageCredential> newCredentials =
        ImmutableList.of(
            StorageCredential.create(
                "gs://bucket/coder_table", ImmutableMap.of("gcs.oauth2.token", "new-token")));
    ((SupportsStorageCredentials) table.io()).setCredentials(newCredentials);
    SerializableTableSpec refreshed =
        CoderUtils.clone(coder, TestFixtures.tableSpec(tableId, table));
    assertEquals(
        newCredentials, ((SupportsStorageCredentials) refreshed.getFileIO()).credentials());
    assertNotSame(decoded.getFileIO(), refreshed.getFileIO());
  }

  @Test
  public void testFromTableKeepsSecretPlaceholdersInFileIoJson() throws Exception {
    String placeholder = "${type:UpperCaseTestSecret;secret:spec-token}";
    // A table whose FileIO has the resolved catalog properties, as a catalog created from
    // catalogConfig would give.
    Catalog resolvedCatalog =
        CatalogUtil.loadCatalog(
            CatalogUtil.ICEBERG_CATALOG_HADOOP,
            "hadoop",
            ImmutableMap.of(
                CatalogProperties.WAREHOUSE_LOCATION,
                warehouseLocation,
                "custom.token",
                "SPEC-TOKEN"),
            new Configuration());
    TableIdentifier tableId = TableIdentifier.of("default", "secret_spec");
    Table table = resolvedCatalog.createTable(tableId, TestFixtures.SCHEMA);
    assertEquals("SPEC-TOKEN", table.io().properties().get("custom.token"));
    IcebergCatalogConfig catalogConfig =
        IcebergCatalogConfig.builder()
            .setCatalogName("hadoop")
            .setCatalogProperties(
                ImmutableMap.of(
                    CatalogProperties.WAREHOUSE_LOCATION,
                    warehouseLocation,
                    "custom.token",
                    placeholder))
            .build();

    SerializableTableSpec spec =
        SerializableTableSpec.fromTable(tableId.toString(), table, catalogConfig);
    assertEquals(
        placeholder, FileIOParser.fromJson(spec.getFileIoJson()).properties().get("custom.token"));
    assertFalse(spec.getFileIoJson(), spec.getFileIoJson().contains("SPEC-TOKEN"));
    assertFalse(spec.toString(), spec.toString().contains("SPEC-TOKEN"));

    // The FileIO of a decoded spec, e.g. from a side input, gets the resolved value.
    SerializableTableSpec decoded = CoderUtils.clone(SerializableTableSpec.getCoder(), spec);
    assertEquals(spec.getFileIoJson(), decoded.getFileIoJson());
    assertEquals("SPEC-TOKEN", decoded.getFileIO().properties().get("custom.token"));

    // Without the catalog config, the FileIO JSON has the resolved value.
    assertTrue(TestFixtures.tableSpec(table).getFileIoJson().contains("SPEC-TOKEN"));
  }

  @Test
  public void testFileIOFetchesEachSecretOnce() throws Exception {
    String secret = "spec-fetch-once-" + System.nanoTime();
    InMemoryFileIO fileIO = new InMemoryFileIO();
    fileIO.initialize(
        ImmutableMap.of("custom.token", "${type:CountingTestSecret;secret:" + secret + "}"));
    Table table =
        catalog.createTable(TableIdentifier.of("default", "fetch_once"), TestFixtures.SCHEMA);
    SerializableTableSpec spec =
        TestFixtures.tableSpec(table).toBuilder()
            .setFileIoJson(FileIOParser.toJson(fileIO))
            .build();

    // Each side input update decodes new copies of the spec, and the copies share one FileIO. The
    // decoded copies are kept reachable, so the shared FileIO isn't released in between.
    List<SerializableTableSpec> decodedSpecs = new ArrayList<>();
    SerializableTableSpec first = CoderUtils.clone(SerializableTableSpec.getCoder(), spec);
    decodedSpecs.add(first);
    FileIO sharedFileIO = first.getFileIO(new Configuration());
    assertEquals(secret, sharedFileIO.properties().get("custom.token"));
    for (int i = 0; i < 2; i++) {
      SerializableTableSpec decoded = CoderUtils.clone(SerializableTableSpec.getCoder(), spec);
      decodedSpecs.add(decoded);
      assertSame(sharedFileIO, decoded.getFileIO(new Configuration()));
    }
    // A spec with different FileIO JSON doesn't share the FileIO, but shares the cached secret.
    InMemoryFileIO otherFileIO = new InMemoryFileIO();
    otherFileIO.initialize(
        ImmutableMap.of(
            "custom.token",
            "${type:CountingTestSecret;secret:" + secret + "}",
            "custom.other",
            "value"));
    SerializableTableSpec otherSpec =
        spec.toBuilder().setFileIoJson(FileIOParser.toJson(otherFileIO)).build();
    SerializableTableSpec decodedOther =
        CoderUtils.clone(SerializableTableSpec.getCoder(), otherSpec);
    decodedSpecs.add(decodedOther);
    FileIO otherResolved = decodedOther.getFileIO(new Configuration());
    assertNotSame(sharedFileIO, otherResolved);
    assertEquals(secret, otherResolved.properties().get("custom.token"));
    assertEquals(1, TestSecretRegistrar.fetches(secret));
    assertEquals(4, decodedSpecs.size());
  }

  @Test
  public void testSharedFileIOClosedOnceNoSpecUsesIt() throws Exception {
    InMemoryFileIO fileIO = new InMemoryFileIO();
    fileIO.initialize(ImmutableMap.of(CatalogProperties.WAREHOUSE_LOCATION, warehouseLocation));
    Table table =
        catalog.createTable(TableIdentifier.of("default", "closed_io"), TestFixtures.SCHEMA);
    SerializableTableSpec spec =
        TestFixtures.tableSpec(table).toBuilder().setFileIO(fileIO).build();

    // Only a decoded copy uses the shared FileIO, and that copy is unreachable once this returns
    InMemoryFileIO shared =
        (InMemoryFileIO) CoderUtils.clone(SerializableTableSpec.getCoder(), spec).getFileIO();

    await()
        .atMost(30, TimeUnit.SECONDS)
        .until(
            () -> {
              System.gc();
              return shared.isClosed();
            });
  }

  @Test
  @SuppressWarnings("ReferenceEquality")
  public void testConcurrentGetterInitializationThreadSafety() throws Exception {
    TableIdentifier tableId = TableIdentifier.of("default", "concurrent_table");
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(COMPLEX_SCHEMA).bucket("name", 8).build();
    Table table =
        catalog.buildTable(tableId, COMPLEX_SCHEMA).withPartitionSpec(partitionSpec).create();

    SerializableTableSpec spec = TestFixtures.tableSpec(tableId, table);

    int numThreads = 16;
    ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    CountDownLatch startLatch = new CountDownLatch(1);
    List<Future<Void>> futures = new ArrayList<>();

    try {
      for (int i = 0; i < numThreads; i++) {
        futures.add(
            executor.submit(
                () -> {
                  startLatch.await();
                  Schema schema = spec.getSchema();
                  Map<Integer, Schema> schemas = spec.getSchemas();
                  PartitionSpec ps = spec.getPartitionSpec();
                  Map<Integer, PartitionSpec> specs = spec.getPartitionSpecs();
                  SortOrder so = spec.getSortOrder();
                  Map<Integer, SortOrder> orders = spec.getSortOrders();
                  TableIdentifier ti = spec.getTableIdentifier();
                  FileIO io = spec.getFileIO();
                  List<EncryptedKey> keys = spec.getEncryptedKeys();

                  if (schema == null
                      || schemas == null
                      || ps == null
                      || specs == null
                      || so == null
                      || orders == null
                      || ti == null
                      || io == null
                      || keys == null) {
                    throw new IllegalStateException("Getter returned null");
                  }
                  if (schemas != spec.getSchemas()
                      || specs != spec.getPartitionSpecs()
                      || orders != spec.getSortOrders()
                      || io != spec.getFileIO()
                      || keys != spec.getEncryptedKeys()) {
                    throw new IllegalStateException("Getter returned non-identical instance");
                  }
                  return null;
                }));
      }

      startLatch.countDown();
      for (Future<Void> future : futures) {
        future.get(10, TimeUnit.SECONDS);
      }
    } finally {
      executor.shutdown();
    }
  }

  @Test
  public void testHistoricalSortOrderWithDroppedColumn() {
    TableIdentifier tableId = TableIdentifier.of("default", "historical_sort_table");
    Schema v1Schema =
        new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "name", Types.StringType.get()),
            optional(3, "dropped_col", Types.StringType.get()));

    SortOrder v1SortOrder =
        SortOrder.builderFor(v1Schema)
            .sortBy("dropped_col", SortDirection.ASC, NullOrder.NULLS_FIRST)
            .build();

    Table table = catalog.buildTable(tableId, v1Schema).withSortOrder(v1SortOrder).create();

    int v1OrderId = table.sortOrder().orderId();

    // First replace sort order with one referencing the remaining fields,
    // making v1SortOrder a historical sort order
    table.replaceSortOrder().asc("id").commit();
    int v2OrderId = table.sortOrder().orderId();

    // Then evolve schema by deleting the column that was part of the original sort order
    table.updateSchema().deleteColumn("dropped_col").commit();

    SerializableTableSpec spec = TestFixtures.tableSpec(table);

    assertEquals(v2OrderId, spec.getOrderId());
    assertEquals(table.sortOrder(), spec.getSortOrder());
    assertEquals(1, spec.getSortOrder().fields().get(0).sourceId());

    // Calling getSortOrders() should successfully bind historical sort orders
    // without failing with ValidationException: Cannot find source column
    Map<Integer, SortOrder> sortOrders = spec.getSortOrders();
    assertNotNull(sortOrders);
    assertTrue(sortOrders.containsKey(v1OrderId));
    assertTrue(sortOrders.containsKey(v2OrderId));

    SortOrder historicalOrder = spec.getSortOrder(v1OrderId);
    assertNotNull(historicalOrder);
    assertEquals(v1OrderId, historicalOrder.orderId());
  }

  @Test
  public void testFileIOWithHadoopConfiguration() {
    TableIdentifier tableId = TableIdentifier.of("default", "hadoop_conf_table");
    Table table = catalog.createTable(tableId, TestFixtures.SCHEMA);

    SerializableTableSpec spec = TestFixtures.tableSpec(table);

    // Verify that calling zero-arg getFileIO() first does not pollute cache:
    // subsequent getFileIO(conf) must update configuration on Configurable FileIO
    FileIO fileIO = spec.getFileIO();
    assertNotNull(fileIO);
    assertTrue("FileIO must be Configurable", fileIO instanceof HadoopConfigurable);
    assertNull(((HadoopConfigurable) fileIO).getConf().get("custom.test.prop"));

    Configuration conf = new Configuration();
    conf.set("custom.test.prop", "test-value-123");

    FileIO configuredFileIO = spec.getFileIO(conf);
    assertEquals(fileIO, configuredFileIO);
    assertEquals(
        "test-value-123",
        ((HadoopConfigurable) configuredFileIO).getConf().get("custom.test.prop"));
  }
}
