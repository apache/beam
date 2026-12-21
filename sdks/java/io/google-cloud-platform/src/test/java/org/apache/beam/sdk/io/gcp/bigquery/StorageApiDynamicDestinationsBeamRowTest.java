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
package org.apache.beam.sdk.io.gcp.bigquery;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.beam.sdk.io.gcp.testing.FakeDatasetService;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link StorageApiDynamicDestinationsBeamRow}. */
@RunWith(JUnit4.class)
public class StorageApiDynamicDestinationsBeamRowTest {

  private static final Schema SCHEMA =
      Schema.builder().addField("id", FieldType.INT64).addField("name", FieldType.STRING).build();

  private static final Schema REORDERED_SCHEMA =
      Schema.builder().addField("name", FieldType.STRING).addField("id", FieldType.INT64).build();

  private static class TestDynamicDestinations extends DynamicDestinations<Row, String> {
    @Override
    public String getDestination(@Nullable ValueInSingleWindow<Row> element) {
      return "dest";
    }

    @Override
    public TableDestination getTable(String destination) {
      return new TableDestination(destination, null);
    }

    @Override
    public @Nullable TableSchema getSchema(String destination) {
      return null;
    }

    @Override
    public List<PCollectionView<?>> getSideInputs() {
      return Collections.emptyList();
    }
  }

  @Test
  public void testMemoizesMessageConverterAcrossDestinations() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    StorageApiDynamicDestinationsBeamRow<Row, String> destinations =
        new StorageApiDynamicDestinationsBeamRow<>(
            new TestDynamicDestinations(), SCHEMA, r -> r, null, false);
    BigQueryServices.DatasetService ds = new FakeDatasetService();
    BigQueryServices.WriteStreamService ws =
        (BigQueryServices.WriteStreamService)
            Proxy.newProxyInstance(
                BigQueryServices.WriteStreamService.class.getClassLoader(),
                new Class<?>[] {BigQueryServices.WriteStreamService.class},
                (proxy, method, args) -> null);

    StorageApiDynamicDestinations.MessageConverter<Row> c1 =
        destinations.getMessageConverter("proj:ds.table1", options, ds, ws);
    StorageApiDynamicDestinations.MessageConverter<Row> c2 =
        destinations.getMessageConverter("proj:ds.table2", options, ds, ws);
    assertSame(c1, c2);
  }

  @Test
  public void testToMessageFastPathFallbackAndCdc() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    StorageApiDynamicDestinationsBeamRow<Row, String> destinations =
        new StorageApiDynamicDestinationsBeamRow<>(
            new TestDynamicDestinations(),
            SCHEMA,
            r -> r,
            (info, r) -> new TableRow().set("id", r.getInt64("id")),
            true);
    BigQueryServices.DatasetService ds = new FakeDatasetService();
    BigQueryServices.WriteStreamService ws =
        (BigQueryServices.WriteStreamService)
            Proxy.newProxyInstance(
                BigQueryServices.WriteStreamService.class.getClassLoader(),
                new Class<?>[] {BigQueryServices.WriteStreamService.class},
                (proxy, method, args) -> null);

    StorageApiDynamicDestinationsBeamRow<Row, String>.BeamRowConverter converter =
        (StorageApiDynamicDestinationsBeamRow<Row, String>.BeamRowConverter)
            destinations.getMessageConverter("proj:ds.table1", options, ds, ws);
    assertNotNull(converter.rowSerializer);
    assertNotNull(converter.cdcRowSerializer);

    // Fast path: matching schema
    Row matchingRow =
        Row.withSchema(SCHEMA).withFieldValue("id", 10L).withFieldValue("name", "alice").build();
    StorageApiWritePayload fastPayload =
        converter.toMessage(
            matchingRow, null, TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    DynamicMessage parsedFast =
        DynamicMessage.parseFrom(converter.descriptor, fastPayload.getPayload());
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(converter.descriptor, matchingRow, null, -1),
        parsedFast);
    TableRow failsafeRow = fastPayload.getFailsafeTableRow();
    assertNotNull(failsafeRow);
    assertEquals(10L, ((Number) failsafeRow.get("id")).longValue());

    // Fallback path: different schema (reordered fields)
    Row reorderedRow =
        Row.withSchema(REORDERED_SCHEMA)
            .withFieldValue("name", "bob")
            .withFieldValue("id", 20L)
            .build();
    StorageApiWritePayload fallbackPayload =
        converter.toMessage(
            reorderedRow, null, TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    DynamicMessage parsedFallback =
        DynamicMessage.parseFrom(converter.descriptor, fallbackPayload.getPayload());
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(converter.descriptor, reorderedRow, null, -1),
        parsedFallback);

    // CDC path
    RowMutationInformation cdcInfo =
        RowMutationInformation.of(RowMutationInformation.MutationType.UPSERT, "0001");
    StorageApiWritePayload cdcPayload =
        converter.toMessage(
            matchingRow, cdcInfo, TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    Descriptor cdcDescriptor = converter.cdcDescriptor;
    assertNotNull(cdcDescriptor);
    DynamicMessage parsedCdc = DynamicMessage.parseFrom(cdcDescriptor, cdcPayload.getPayload());
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(cdcDescriptor, matchingRow, "UPSERT", "0001"),
        parsedCdc);

    // Sanity-check ValueInSingleWindow unused import avoidance
    assertEquals(
        "dest",
        destinations.getDestination(
            ValueInSingleWindow.of(
                matchingRow, Instant.EPOCH, GlobalWindow.INSTANCE, PaneInfo.NO_FIRING)));
  }

  @Test
  public void testSchemaUuidAndStructuralEqualsMatchAndCdcDisabledError() throws Exception {
    PipelineOptions options = PipelineOptionsFactory.create();
    StorageApiDynamicDestinationsBeamRow<Row, String> destinations =
        new StorageApiDynamicDestinationsBeamRow<>(
            new TestDynamicDestinations(), SCHEMA, r -> r, null, false);
    BigQueryServices.DatasetService ds = new FakeDatasetService();
    BigQueryServices.WriteStreamService ws =
        (BigQueryServices.WriteStreamService)
            Proxy.newProxyInstance(
                BigQueryServices.WriteStreamService.class.getClassLoader(),
                new Class<?>[] {BigQueryServices.WriteStreamService.class},
                (proxy, method, args) -> null);

    StorageApiDynamicDestinationsBeamRow<Row, String>.BeamRowConverter converter =
        (StorageApiDynamicDestinationsBeamRow<Row, String>.BeamRowConverter)
            destinations.getMessageConverter("proj:ds.table1", options, ds, ws);
    assertNotNull(converter.rowSerializer);
    assertNull(converter.cdcRowSerializer);

    // Distinct Schema instance with same UUID
    Schema sameUuidSchema =
        Schema.builder().addField("id", FieldType.INT64).addField("name", FieldType.STRING).build();
    sameUuidSchema.setUUID(SCHEMA.getUUID());
    Row sameUuidRow =
        Row.withSchema(sameUuidSchema).withFieldValue("id", 1L).withFieldValue("name", "u").build();
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(converter.descriptor, sameUuidRow, null, -1),
        DynamicMessage.parseFrom(
            converter.descriptor,
            converter
                .toMessage(sameUuidRow, null, TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT)
                .getPayload()));

    // Distinct Schema instance with different UUID (structural equals match)
    Schema diffUuidSchema =
        Schema.builder().addField("id", FieldType.INT64).addField("name", FieldType.STRING).build();
    diffUuidSchema.setUUID(UUID.randomUUID());
    Row diffUuidRow =
        Row.withSchema(diffUuidSchema).withFieldValue("id", 2L).withFieldValue("name", "s").build();
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(converter.descriptor, diffUuidRow, null, -1),
        DynamicMessage.parseFrom(
            converter.descriptor,
            converter
                .toMessage(diffUuidRow, null, TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT)
                .getPayload()));

    // CDC mutation when usesCdc == false throws IllegalStateException
    RowMutationInformation cdcInfo =
        RowMutationInformation.of(RowMutationInformation.MutationType.UPSERT, "0001");
    assertThrows(
        IllegalStateException.class,
        () ->
            converter.toMessage(
                diffUuidRow, cdcInfo, TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT));

    // Non-proto-compatible field name: BeamRowConverter constructs cleanly with null serializer
    // and falls back to BeamRowToStorageApiProto.messageFromBeamRow in toMessage()
    Schema nonProtoSchema =
        Schema.builder()
            .addField("ok", FieldType.STRING)
            .addNullableField("bad-name!", FieldType.STRING)
            .build();
    StorageApiDynamicDestinationsBeamRow<Row, String> nonProtoDestinations =
        new StorageApiDynamicDestinationsBeamRow<>(
            new TestDynamicDestinations(), nonProtoSchema, r -> r, null, false);
    StorageApiDynamicDestinationsBeamRow<Row, String>.BeamRowConverter nonProtoConverter =
        (StorageApiDynamicDestinationsBeamRow<Row, String>.BeamRowConverter)
            nonProtoDestinations.getMessageConverter("proj:ds.table1", options, ds, ws);
    assertNull(nonProtoConverter.rowSerializer);

    Schema okOnlySchema = Schema.builder().addField("ok", FieldType.STRING).build();
    Row okOnlyRow = Row.withSchema(okOnlySchema).withFieldValue("ok", "fallback-value").build();
    StorageApiWritePayload nonProtoPayload =
        nonProtoConverter.toMessage(
            okOnlyRow, null, TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
    assertEquals(
        BeamRowToStorageApiProto.messageFromBeamRow(
            nonProtoConverter.descriptor, okOnlyRow, null, -1),
        DynamicMessage.parseFrom(nonProtoConverter.descriptor, nonProtoPayload.getPayload()));

    Row nonProtoRow =
        Row.withSchema(nonProtoSchema).attachValues(java.util.Arrays.asList("ok", "bad"));
    assertThrows(
        NullPointerException.class,
        () ->
            nonProtoConverter.toMessage(
                nonProtoRow, null, TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT));
  }
}
