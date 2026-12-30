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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.api.services.bigquery.model.Table;
import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableReference;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.StringValue;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.CreateDisposition;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiDynamicDestinations.MessageConverter;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.ErrorCollector;
import org.apache.beam.sdk.io.gcp.testing.FakeBigQueryServices;
import org.apache.beam.sdk.io.gcp.testing.FakeDatasetService;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.MultiOutputReceiver;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.OutputBuilder;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Unit tests for {@link ConvertMessagesDoFn}, {@link StorageApiWritePayload}, {@link
 * TwoLevelMessageConverterCache}, and {@link StorageApiDynamicDestinations} timestamp/schema-hash
 * construction.
 */
@RunWith(JUnit4.class)
public class ConvertMessagesDoFnTest {

  private static final TableSchema BASE_TABLE_SCHEMA =
      new TableSchema()
          .setFields(
              Arrays.asList(
                  new TableFieldSchema().setName("id").setType("INT64").setMode("NULLABLE"),
                  new TableFieldSchema().setName("name").setType("STRING").setMode("NULLABLE")));

  private FakeDatasetService fakeDatasetService;
  private FakeBigQueryServices fakeBqServices;
  private PipelineOptions options;

  @Before
  public void setUp() throws Exception {
    FakeDatasetService.setUp();
    fakeDatasetService = new FakeDatasetService();
    fakeDatasetService.createDataset("project", "dataset", "", "", null);
    fakeBqServices = new FakeBigQueryServices().withDatasetService(fakeDatasetService);
    options = PipelineOptionsFactory.create();
  }

  private String createTable(TableSchema schema) throws Exception {
    String tableId = "table_" + UUID.randomUUID().toString().replace("-", "");
    TableReference ref =
        new TableReference().setProjectId("project").setDatasetId("dataset").setTableId(tableId);
    fakeDatasetService.createTable(new Table().setTableReference(ref).setSchema(schema));
    return "project:dataset." + tableId;
  }

  private static <T> DynamicDestinations<T, String> staticDestinations(
      String tableSpec, @Nullable TableSchema schema) {
    return new DynamicDestinations<T, String>() {
      @Override
      public String getDestination(@Nullable ValueInSingleWindow<T> element) {
        return tableSpec;
      }

      @Override
      public TableDestination getTable(String destination) {
        return new TableDestination(destination, null);
      }

      @Override
      public @Nullable TableSchema getSchema(String destination) {
        return schema;
      }

      @Override
      public List<PCollectionView<?>> getSideInputs() {
        return Collections.emptyList();
      }
    };
  }

  private static final class RecordingMultiOutputReceiver implements MultiOutputReceiver {
    final List<TimestampedValue<KV<String, StorageApiWritePayload>>> successes = new ArrayList<>();
    final List<TimestampedValue<BigQueryStorageApiInsertError>> failedWrites = new ArrayList<>();
    final List<TimestampedValue<KV<String, TableRow>>> retries = new ArrayList<>();
    final List<TimestampedValue<BadRecord>> badRecords = new ArrayList<>();

    private final TupleTag<KV<String, StorageApiWritePayload>> successTag;
    private final TupleTag<BigQueryStorageApiInsertError> failedTag;
    private final TupleTag<KV<String, TableRow>> retryTag;
    private final TupleTag<BadRecord> badRecordTag;

    RecordingMultiOutputReceiver(
        TupleTag<KV<String, StorageApiWritePayload>> successTag,
        TupleTag<BigQueryStorageApiInsertError> failedTag,
        TupleTag<KV<String, TableRow>> retryTag,
        TupleTag<BadRecord> badRecordTag) {
      this.successTag = successTag;
      this.failedTag = failedTag;
      this.retryTag = retryTag;
      this.badRecordTag = badRecordTag;
    }

    @Override
    public <T> OutputReceiver<T> get(TupleTag<T> tag) {
      return new OutputReceiver<T>() {
        @Override
        public OutputBuilder<T> builder(T value) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void output(T output) {
          outputWithTimestamp(output, Instant.EPOCH);
        }

        @Override
        @SuppressWarnings("unchecked")
        public void outputWithTimestamp(T output, Instant timestamp) {
          if (tag.equals(successTag)) {
            successes.add(
                TimestampedValue.of((KV<String, StorageApiWritePayload>) output, timestamp));
          } else if (tag.equals(failedTag)) {
            failedWrites.add(
                TimestampedValue.of((BigQueryStorageApiInsertError) output, timestamp));
          } else if (tag.equals(retryTag)) {
            retries.add(TimestampedValue.of((KV<String, TableRow>) output, timestamp));
          } else if (tag.equals(badRecordTag)) {
            badRecords.add(TimestampedValue.of((BadRecord) output, timestamp));
          } else {
            throw new AssertionError("Unexpected output tag: " + tag);
          }
        }
      };
    }

    @Override
    public <T> DoFn.OutputReceiver<org.apache.beam.sdk.values.Row> getRowReceiver(TupleTag<T> tag) {
      throw new UnsupportedOperationException();
    }
  }

  private ConvertMessagesDoFn<String, TableRow> createDoFn(
      StorageApiDynamicDestinations<TableRow, String> dynamicDestinations,
      TupleTag<BigQueryStorageApiInsertError> failedTag,
      TupleTag<KV<String, StorageApiWritePayload>> successTag,
      TupleTag<KV<String, com.google.cloud.bigquery.storage.v1.TableSchema>> patchTag,
      TupleTag<KV<String, TableRow>> retryTag,
      boolean hasSchemaUpdateOptions) {
    return new ConvertMessagesDoFn<>(
        dynamicDestinations,
        fakeBqServices,
        "test-op-" + UUID.randomUUID(),
        failedTag,
        successTag,
        patchTag,
        retryTag,
        null,
        BadRecordRouter.RECORDING_ROUTER,
        KvCoder.of(StringUtf8Coder.of(), TableRowJsonCoder.of()),
        hasSchemaUpdateOptions);
  }

  private List<TimestampedValue<KV<String, com.google.cloud.bigquery.storage.v1.TableSchema>>>
      finishBundleAndCollectPatches(
          ConvertMessagesDoFn<String, TableRow> doFn,
          TupleTag<KV<String, com.google.cloud.bigquery.storage.v1.TableSchema>> patchTag)
          throws Exception {
    List<TimestampedValue<KV<String, com.google.cloud.bigquery.storage.v1.TableSchema>>> patches =
        new ArrayList<>();
    DoFn<KV<String, TableRow>, KV<String, StorageApiWritePayload>> baseDoFn = doFn;
    doFn.finishBundle(
        baseDoFn.new FinishBundleContext() {
          @Override
          public PipelineOptions getPipelineOptions() {
            return options;
          }

          @Override
          public void output(
              KV<String, StorageApiWritePayload> output, Instant timestamp, BoundedWindow window) {
            throw new UnsupportedOperationException();
          }

          @Override
          @SuppressWarnings("unchecked")
          public <T> void output(
              TupleTag<T> tag, T output, Instant timestamp, BoundedWindow window) {
            assertEquals(patchTag, tag);
            assertEquals(GlobalWindow.INSTANCE, window);
            patches.add(
                TimestampedValue.of(
                    (KV<String, com.google.cloud.bigquery.storage.v1.TableSchema>) output,
                    timestamp));
          }
        });
    return patches;
  }

  @Test
  public void testProcessElementSuccessSchemaUpgradeAndMixedError() throws Exception {
    String tableSpec = createTable(BASE_TABLE_SCHEMA);
    StorageApiDynamicDestinationsTableRow<TableRow, String> destinations =
        new StorageApiDynamicDestinationsTableRow<>(
            staticDestinations(tableSpec, BASE_TABLE_SCHEMA),
            BigQueryIO.TableRowFormatFunction.fromSerializableFunction(r -> r),
            null,
            false,
            CreateDisposition.CREATE_NEVER,
            false,
            false,
            true);

    TupleTag<BigQueryStorageApiInsertError> failedTag = new TupleTag<>("failed");
    TupleTag<KV<String, StorageApiWritePayload>> successTag = new TupleTag<>("success");
    TupleTag<KV<String, com.google.cloud.bigquery.storage.v1.TableSchema>> patchTag =
        new TupleTag<>("patch");
    TupleTag<KV<String, TableRow>> retryTag = new TupleTag<>("retry");
    TupleTag<BadRecord> badRecordTag = BadRecordRouter.BAD_RECORD_TAG;

    ConvertMessagesDoFn<String, TableRow> doFn =
        createDoFn(destinations, failedTag, successTag, patchTag, retryTag, true);
    RecordingMultiOutputReceiver receiver =
        new RecordingMultiOutputReceiver(successTag, failedTag, retryTag, badRecordTag);

    Instant t1 = Instant.ofEpochMilli(1000L);
    Instant t2 = Instant.ofEpochMilli(2000L);
    Instant t3 = Instant.ofEpochMilli(3000L);
    Instant t4 = Instant.ofEpochMilli(4000L);

    @SuppressWarnings("unchecked")
    DoFn<KV<String, TableRow>, KV<String, StorageApiWritePayload>>.ProcessContext processContext =
        mock(DoFn.ProcessContext.class);
    when(processContext.getPipelineOptions()).thenReturn(options);

    doFn.startBundle();
    // 1 & 2: Valid rows exercise converter cache miss then getIfPresent cache hit.
    TableRow valid1 = new TableRow().set("id", 1L).set("name", "a");
    TableRow valid2 = new TableRow().set("id", 2L).set("name", "b");
    doFn.processElement(processContext, options, KV.of(tableSpec, valid1), t1, receiver);
    doFn.processElement(processContext, options, KV.of(tableSpec, valid2), t2, receiver);

    assertEquals(2, receiver.successes.size());
    assertEquals(t1, receiver.successes.get(0).getValue().getValue().getTimestamp());
    assertEquals(t2, receiver.successes.get(1).getValue().getValue().getTimestamp());
    assertNotNull(receiver.successes.get(0).getValue().getValue().getSchemaHash());
    assertArrayEquals(
        receiver.successes.get(0).getValue().getValue().getSchemaHash(),
        receiver.successes.get(1).getValue().getValue().getSchemaHash());

    // 3: Pure schema-upgradeable error (unknown field) routes to retry + patch.
    TableRow unknownOnly = new TableRow().set("id", 3L).set("new_col", "hello");
    doFn.processElement(processContext, options, KV.of(tableSpec, unknownOnly), t3, receiver);
    assertEquals(2, receiver.successes.size());
    assertEquals(1, receiver.retries.size());
    assertEquals(unknownOnly, receiver.retries.get(0).getValue().getValue());
    assertEquals(t3, receiver.retries.get(0).getTimestamp());
    assertTrue(receiver.failedWrites.isEmpty());

    // 4: Mixed error (unknown field collected before fatal conversion failure) routes ONLY to
    // failedWrites (never duplicated to retry), while still contributing its schema patch.
    TableRow mixedRow = new TableRow().set("another_col", "x").set("id", "not_a_number");
    doFn.processElement(processContext, options, KV.of(tableSpec, mixedRow), t4, receiver);
    assertEquals(2, receiver.successes.size());
    assertEquals(1, receiver.retries.size());
    assertEquals(1, receiver.failedWrites.size());
    assertEquals(t4, receiver.failedWrites.get(0).getTimestamp());

    List<TimestampedValue<KV<String, com.google.cloud.bigquery.storage.v1.TableSchema>>> patches =
        finishBundleAndCollectPatches(doFn, patchTag);
    assertEquals(1, patches.size());
    assertEquals(t3, patches.get(0).getTimestamp());
    List<String> patchedFieldNames = new ArrayList<>();
    patches
        .get(0)
        .getValue()
        .getValue()
        .getFieldsList()
        .forEach(f -> patchedFieldNames.add(f.getName()));
    assertTrue(patchedFieldNames.contains("new_col"));
    assertTrue(patchedFieldNames.contains("another_col"));
    doFn.onTeardown();
  }

  @Test
  public void testHandleProcessElementsBatchAndBadRecords() throws Exception {
    String tableSpec = createTable(BASE_TABLE_SCHEMA);
    StorageApiDynamicDestinations<TableRow, String> throwingDestinations =
        new StorageApiDynamicDestinations<TableRow, String>(
            staticDestinations(tableSpec, BASE_TABLE_SCHEMA)) {
          @Override
          public MessageConverter<TableRow> getMessageConverter(
              String destination,
              PipelineOptions pipelineOptions,
              BigQueryServices.DatasetService datasetService,
              BigQueryServices.WriteStreamService writeStreamService) {
            return new MessageConverter<TableRow>() {
              @Override
              public com.google.cloud.bigquery.storage.v1.TableSchema getTableSchema() {
                return TableRowToStorageApiProto.schemaToProtoTableSchema(BASE_TABLE_SCHEMA);
              }

              @Override
              public DescriptorProtos.DescriptorProto getDescriptor(boolean includeCdcColumns) {
                throw new UnsupportedOperationException();
              }

              @Override
              public StorageApiWritePayload toMessage(
                  TableRow element,
                  @Nullable RowMutationInformation rowMutationInformation,
                  ErrorCollector collectedExceptions)
                  throws Exception {
                Object mode = element.get("mode");
                if ("runtime_err".equals(mode)) {
                  throw new IllegalStateException("boom");
                }
                if ("failsafe_err".equals(mode)) {
                  throw new TableRowToStorageApiProto.SchemaDoesntMatchException("bad schema");
                }
                if ("upgrade".equals(mode)) {
                  collectedExceptions.collect(
                      new TableRowToStorageApiProto.SchemaTooNarrowException(
                          "missing", "extra_col", false, false));
                }
                return StorageApiWritePayload.of(new byte[] {1, 2}, null, null);
              }

              @Override
              public TableRow toFailsafeTableRow(TableRow element) {
                throw new IllegalArgumentException("cannot failsafe");
              }

              @Override
              public void updateSchemaFromTable() {}
            };
          }
        };

    TupleTag<BigQueryStorageApiInsertError> failedTag = new TupleTag<>("failed");
    TupleTag<KV<String, StorageApiWritePayload>> successTag = new TupleTag<>("success");
    TupleTag<KV<String, com.google.cloud.bigquery.storage.v1.TableSchema>> patchTag =
        new TupleTag<>("patch");
    TupleTag<KV<String, TableRow>> retryTag = new TupleTag<>("retry");
    TupleTag<BadRecord> badRecordTag = BadRecordRouter.BAD_RECORD_TAG;

    ConvertMessagesDoFn<String, TableRow> doFn =
        createDoFn(throwingDestinations, failedTag, successTag, patchTag, retryTag, true);
    RecordingMultiOutputReceiver receiver =
        new RecordingMultiOutputReceiver(successTag, failedTag, retryTag, badRecordTag);

    MessageConverter<TableRow> converter =
        throwingDestinations.getMessageConverter(tableSpec, options, fakeDatasetService, null);
    Instant ts = Instant.ofEpochMilli(5000L);

    // Exercise default MessageConverter.toMessage(..., timestamp) with null and non-null ts.
    StorageApiWritePayload withTs =
        converter.toMessage(
            new TableRow().set("mode", "ok"), null, ErrorCollector.DONT_COLLECT, ts);
    assertEquals(ts, withTs.getTimestamp());
    StorageApiWritePayload noTs =
        converter.toMessage(
            new TableRow().set("mode", "ok"), null, ErrorCollector.DONT_COLLECT, null);
    assertNull(noTs.getTimestamp());

    // Multi-element handleProcessElements batch covering success, bad records, and unprocessed.
    List<TimestampedValue<KV<String, TableRow>>> batch =
        Arrays.asList(
            TimestampedValue.of(KV.of(tableSpec, new TableRow().set("mode", "ok")), ts),
            TimestampedValue.of(KV.of(tableSpec, new TableRow().set("mode", "runtime_err")), ts),
            TimestampedValue.of(KV.of(tableSpec, new TableRow().set("mode", "failsafe_err")), ts),
            TimestampedValue.of(KV.of(tableSpec, new TableRow().set("mode", "upgrade")), ts));

    ErrorCollector collector = UpgradeTableSchema.newErrorCollector();
    List<TimestampedValue<KV<String, TableRow>>> unprocessed = new ArrayList<>();
    doFn.handleProcessElements(converter, batch, receiver, collector).forEach(unprocessed::add);

    assertEquals(1, receiver.successes.size());
    assertEquals(2, receiver.badRecords.size());
    assertEquals(1, unprocessed.size());
    assertEquals("upgrade", unprocessed.get(0).getValue().getValue().get("mode"));
  }

  @Test
  public void testUpdateSchemaFromTableSkipsRebuildWhenUnchanged() throws Exception {
    String tableSpec = createTable(BASE_TABLE_SCHEMA);
    StorageApiDynamicDestinationsTableRow<TableRow, String> destinations =
        new StorageApiDynamicDestinationsTableRow<>(
            staticDestinations(tableSpec, BASE_TABLE_SCHEMA),
            BigQueryIO.TableRowFormatFunction.fromSerializableFunction(r -> r),
            null,
            false,
            CreateDisposition.CREATE_NEVER,
            false,
            false,
            true);

    MessageConverter<TableRow> converter =
        destinations.getMessageConverter(
            tableSpec, options, fakeDatasetService, fakeDatasetService);

    com.google.cloud.bigquery.storage.v1.TableSchema initialProtoSchema =
        converter.getTableSchema();
    converter.updateSchemaFromTable();
    assertSame(
        "Unchanged table schema should not rebuild TableRowConverter",
        initialProtoSchema,
        converter.getTableSchema());

    // Update the backing table schema in FakeDatasetService and verify delegate is replaced.
    TableSchema updatedSchema =
        new TableSchema()
            .setFields(
                Arrays.asList(
                    new TableFieldSchema().setName("id").setType("INT64").setMode("NULLABLE"),
                    new TableFieldSchema().setName("name").setType("STRING").setMode("NULLABLE"),
                    new TableFieldSchema().setName("extra").setType("STRING").setMode("NULLABLE")));
    String tableId = tableSpec.substring(tableSpec.indexOf('.') + 1);
    TableReference ref =
        new TableReference().setProjectId("project").setDatasetId("dataset").setTableId(tableId);
    fakeDatasetService.patchTableDescription(ref, "updated");
    fakeDatasetService.deleteTable(ref);
    fakeDatasetService.createTable(new Table().setTableReference(ref).setSchema(updatedSchema));

    converter.updateSchemaFromTable();
    assertNotSame(initialProtoSchema, converter.getTableSchema());
    assertEquals(3, converter.getTableSchema().getFieldsCount());
  }

  @Test
  public void testToMessageWithTimestampAcrossConverters() throws Exception {
    Instant ts = Instant.ofEpochMilli(123456L);

    // 1. BeamRow converter
    Schema beamSchema =
        Schema.builder().addField("id", FieldType.INT64).addField("name", FieldType.STRING).build();
    StorageApiDynamicDestinationsBeamRow<Row, String> beamDest =
        new StorageApiDynamicDestinationsBeamRow<>(
            staticDestinations("project:dataset.t", null), beamSchema, r -> r, null, false);
    MessageConverter<Row> beamConv =
        beamDest.getMessageConverter("project:dataset.t", options, fakeDatasetService, null);
    Row row = Row.withSchema(beamSchema).addValues(42L, "alice").build();
    StorageApiWritePayload beamPayload =
        beamConv.toMessage(row, null, ErrorCollector.DONT_COLLECT, ts);
    assertEquals(ts, beamPayload.getTimestamp());
    assertNull(beamConv.toMessage(row, null, ErrorCollector.DONT_COLLECT).getTimestamp());

    // 2. GenericRecord converter
    org.apache.avro.Schema avroSchema =
        SchemaBuilder.record("Rec").fields().requiredLong("id").requiredString("name").endRecord();
    StorageApiDynamicDestinationsGenericRecord<GenericRecord, String> avroDest =
        new StorageApiDynamicDestinationsGenericRecord<>(
            staticDestinations("project:dataset.t", null),
            s -> avroSchema,
            AvroWriteRequest::getElement,
            null,
            false);
    MessageConverter<GenericRecord> avroConv =
        avroDest.getMessageConverter("project:dataset.t", options, fakeDatasetService, null);
    GenericRecord record = new GenericData.Record(avroSchema);
    record.put("id", 7L);
    record.put("name", "bob");
    StorageApiWritePayload avroPayload =
        avroConv.toMessage(record, null, ErrorCollector.DONT_COLLECT, ts);
    assertEquals(ts, avroPayload.getTimestamp());
    assertNull(avroConv.toMessage(record, null, ErrorCollector.DONT_COLLECT).getTimestamp());

    // 3. Proto converter
    TableSchema stringValueSchema =
        new TableSchema()
            .setFields(
                Collections.singletonList(
                    new TableFieldSchema().setName("value").setType("STRING").setMode("NULLABLE")));
    StorageApiDynamicDestinationsProto<StringValue, String> protoDest =
        new StorageApiDynamicDestinationsProto<>(
            staticDestinations("project:dataset.t", stringValueSchema), StringValue.class, null);
    MessageConverter<StringValue> protoConv =
        protoDest.getMessageConverter("project:dataset.t", options, fakeDatasetService, null);
    StringValue protoVal = StringValue.of("hello");
    StorageApiWritePayload protoPayload =
        protoConv.toMessage(protoVal, null, ErrorCollector.DONT_COLLECT, ts);
    assertEquals(ts, protoPayload.getTimestamp());
    assertArrayEquals(protoVal.toByteArray(), protoPayload.getPayload());
    assertNull(protoConv.toMessage(protoVal, null, ErrorCollector.DONT_COLLECT).getTimestamp());
  }
}
