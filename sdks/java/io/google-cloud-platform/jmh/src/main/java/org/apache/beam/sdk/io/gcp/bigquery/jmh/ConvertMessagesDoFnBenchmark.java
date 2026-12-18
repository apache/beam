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
package org.apache.beam.sdk.io.gcp.bigquery.jmh;

import com.google.api.services.bigquery.model.TableSchema;
import java.io.Serializable;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryOptions;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServices;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryStorageApiInsertError;
import org.apache.beam.sdk.io.gcp.bigquery.ConvertMessagesDoFn;
import org.apache.beam.sdk.io.gcp.bigquery.DynamicDestinations;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiBenchmarkBridge;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiWritePayload;
import org.apache.beam.sdk.io.gcp.bigquery.TableDestination;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.CausedByDrain;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.OutputBuilder;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.apache.beam.sdk.values.ValueKind;
import org.apache.beam.sdk.values.WindowedValue;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.infra.Blackhole;

/** JMH benchmarks for {@link ConvertMessagesDoFn} and {@code BeamRowToStorageApiProto}. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class ConvertMessagesDoFnBenchmark {

  private static final Schema FLAT_SCHEMA =
      Schema.builder()
          .addField("id", FieldType.INT64)
          .addField("event_ts", FieldType.logicalType(SqlTypes.TIMESTAMP))
          .addField("ingest_ts", FieldType.logicalType(SqlTypes.TIMESTAMP))
          .addField("tenant", FieldType.STRING)
          .addField("region", FieldType.STRING.withNullable(true))
          .addField("bytes_in", FieldType.INT64)
          .addField("bytes_out", FieldType.INT64)
          .addField("latency_ms", FieldType.DOUBLE)
          .addField("is_error", FieldType.BOOLEAN)
          .addField("status_code", FieldType.INT32)
          .build();

  private static final Schema NESTED_CHILD_SCHEMA =
      Schema.builder()
          .addField("sub_id", FieldType.STRING)
          .addField("sub_ts", FieldType.logicalType(SqlTypes.TIMESTAMP))
          .addField("sub_val", FieldType.INT64)
          .build();

  private static final Schema RICH_SCHEMA =
      Schema.builder()
          .addField("id", FieldType.INT64)
          .addField("event_ts", FieldType.logicalType(SqlTypes.TIMESTAMP))
          .addField("event_date", FieldType.logicalType(SqlTypes.DATE))
          .addField("event_time", FieldType.logicalType(SqlTypes.TIME))
          .addField("event_dt", FieldType.logicalType(SqlTypes.DATETIME))
          .addField("amount", FieldType.DECIMAL)
          .addField("payload", FieldType.BYTES)
          .addField("tags", FieldType.array(FieldType.STRING))
          .addField("attrs", FieldType.map(FieldType.STRING, FieldType.INT64))
          .addField("nested", FieldType.row(NESTED_CHILD_SCHEMA))
          .build();

  @State(Scope.Thread)
  public static class BenchmarkState {
    private static final String DEST = "project:dataset.table";
    private static final org.joda.time.Instant JODA_TS = org.joda.time.Instant.now();

    PipelineOptions options;
    ConvertMessagesDoFn<String, Row> flatConvertDoFn;
    ConvertMessagesDoFn<String, Row> richConvertDoFn;
    StorageApiBenchmarkBridge.RowConverter flatConverter;
    StorageApiBenchmarkBridge.RowConverter richConverter;
    KV<String, Row> flatElement;
    KV<String, Row> richElement;
    Row flatRow;
    Row richRow;
    DoFn<KV<String, Row>, KV<String, StorageApiWritePayload>>.ProcessContext flatProcessContext;
    DoFn<KV<String, Row>, KV<String, StorageApiWritePayload>>.ProcessContext richProcessContext;
    BlackholeMultiOutputReceiver stubReceiver;

    @Setup
    @SuppressWarnings("NonCanonicalType")
    public void setup() throws Exception {
      options = PipelineOptionsFactory.create();

      Instant now = Instant.parse("2026-11-04T12:39:07.123456Z");
      flatRow =
          Row.withSchema(FLAT_SCHEMA)
              .withFieldValue("id", 123456789L)
              .withFieldValue("event_ts", now)
              .withFieldValue("ingest_ts", now.plusMillis(50))
              .withFieldValue("tenant", "zdx-nova-prod")
              .withFieldValue("region", "us-central1")
              .withFieldValue("bytes_in", 4096L)
              .withFieldValue("bytes_out", 1024L)
              .withFieldValue("latency_ms", 12.34)
              .withFieldValue("is_error", false)
              .withFieldValue("status_code", 200)
              .build();

      Row childRow =
          Row.withSchema(NESTED_CHILD_SCHEMA)
              .withFieldValue("sub_id", "sub-abc-123")
              .withFieldValue("sub_ts", now)
              .withFieldValue("sub_val", 42L)
              .build();

      Map<String, Long> attrs = new HashMap<>();
      attrs.put("k1", 1L);
      attrs.put("k2", 2L);
      attrs.put("k3", 3L);

      richRow =
          Row.withSchema(RICH_SCHEMA)
              .withFieldValue("id", 987654321L)
              .withFieldValue("event_ts", now)
              .withFieldValue("event_date", LocalDate.of(2026, 11, 4))
              .withFieldValue("event_time", LocalTime.of(12, 39, 7, 123_456_000))
              .withFieldValue("event_dt", LocalDateTime.of(2026, 11, 4, 12, 39, 7, 123_456_000))
              .withFieldValue("amount", new BigDecimal("12345.6789"))
              .withFieldValue("payload", "hello-bigquery".getBytes(StandardCharsets.UTF_8))
              .withFieldValue("tags", Arrays.asList("prod", "us-central1", "v2"))
              .withFieldValue("attrs", attrs)
              .withFieldValue("nested", childRow)
              .build();

      flatElement = KV.of(DEST, flatRow);
      richElement = KV.of(DEST, richRow);

      var flatDestinations =
          StorageApiBenchmarkBridge.newBeamRowDynamicDestinations(
              new StubDynamicDestinations(DEST), FLAT_SCHEMA);
      var richDestinations =
          StorageApiBenchmarkBridge.newBeamRowDynamicDestinations(
              new StubDynamicDestinations(DEST), RICH_SCHEMA);

      BigQueryServices stubServices = new StubBigQueryServices();
      TupleTag<BigQueryStorageApiInsertError> failedTag = new TupleTag<>();
      TupleTag<KV<String, StorageApiWritePayload>> successTag = new TupleTag<>();
      TupleTag<KV<String, com.google.cloud.bigquery.storage.v1.TableSchema>> patchTag =
          new TupleTag<>();
      TupleTag<KV<String, Row>> retryTag = new TupleTag<>();

      flatConvertDoFn =
          StorageApiBenchmarkBridge.newConvertMessagesDoFn(
              flatDestinations,
              stubServices,
              "flatOp",
              failedTag,
              successTag,
              patchTag,
              retryTag,
              BadRecordRouter.THROWING_ROUTER,
              KvCoder.of(StringUtf8Coder.of(), RowCoder.of(FLAT_SCHEMA)),
              false);

      richConvertDoFn =
          StorageApiBenchmarkBridge.newConvertMessagesDoFn(
              richDestinations,
              stubServices,
              "richOp",
              failedTag,
              successTag,
              patchTag,
              retryTag,
              BadRecordRouter.THROWING_ROUTER,
              KvCoder.of(StringUtf8Coder.of(), RowCoder.of(RICH_SCHEMA)),
              false);

      flatConverter =
          StorageApiBenchmarkBridge.getMessageConverter(
              flatDestinations,
              DEST,
              options,
              stubServices.getDatasetService(null),
              stubServices.getWriteStreamService(null));
      richConverter =
          StorageApiBenchmarkBridge.getMessageConverter(
              richDestinations,
              DEST,
              options,
              stubServices.getDatasetService(null),
              stubServices.getWriteStreamService(null));

      stubReceiver = new BlackholeMultiOutputReceiver();
      flatProcessContext =
          createProcessContext(flatConvertDoFn, flatElement, options, stubReceiver);
      richProcessContext =
          createProcessContext(richConvertDoFn, richElement, options, stubReceiver);

      flatConvertDoFn.startBundle();
      richConvertDoFn.startBundle();
    }

    @SuppressWarnings("NonCanonicalType")
    private static DoFn<KV<String, Row>, KV<String, StorageApiWritePayload>>.ProcessContext
        createProcessContext(
            ConvertMessagesDoFn<String, Row> doFn,
            KV<String, Row> element,
            PipelineOptions options,
            BlackholeMultiOutputReceiver receiver) {
      return doFn.new ProcessContext() {
        @Override
        public PipelineOptions getPipelineOptions() {
          return options;
        }

        @Override
        public KV<String, Row> element() {
          return element;
        }

        @Override
        public <T> T sideInput(PCollectionView<T> view) {
          throw new UnsupportedOperationException();
        }

        @Override
        public org.joda.time.Instant timestamp() {
          return JODA_TS;
        }

        @Override
        public PaneInfo pane() {
          return PaneInfo.NO_FIRING;
        }

        @Override
        public @Nullable String currentRecordId() {
          return null;
        }

        @Override
        public @Nullable Long currentRecordOffset() {
          return null;
        }

        @Override
        public CausedByDrain causedByDrain() {
          return CausedByDrain.NORMAL;
        }

        @Override
        public ValueKind valueKind() {
          return ValueKind.INSERT;
        }

        @Override
        public void output(KV<String, StorageApiWritePayload> output) {
          receiver.consume(output);
        }

        @Override
        public void outputWithTimestamp(
            KV<String, StorageApiWritePayload> output, org.joda.time.Instant timestamp) {
          receiver.consume(output);
        }

        @Override
        public <T> void output(TupleTag<T> tag, T output) {
          receiver.consume(output);
        }

        @Override
        public <T> void outputWithTimestamp(
            TupleTag<T> tag, T output, org.joda.time.Instant timestamp) {
          receiver.consume(output);
        }

        @Override
        public void outputWindowedValue(
            KV<String, StorageApiWritePayload> output,
            org.joda.time.Instant timestamp,
            Collection<? extends BoundedWindow> windows,
            PaneInfo paneInfo) {
          receiver.consume(output);
        }

        @Override
        public <T> void outputWindowedValue(
            TupleTag<T> tag,
            T output,
            org.joda.time.Instant timestamp,
            Collection<? extends BoundedWindow> windows,
            PaneInfo paneInfo) {
          receiver.consume(output);
        }

        @Override
        public <T> void outputWindowedValue(TupleTag<T> tag, WindowedValue<T> windowedValue) {
          receiver.consume(windowedValue);
        }

        @Override
        public void outputWindowedValue(
            WindowedValue<KV<String, StorageApiWritePayload>> windowedValue) {
          receiver.consume(windowedValue);
        }
      };
    }

    public org.joda.time.Instant jodaTs() {
      return JODA_TS;
    }
  }

  @Benchmark
  public void convertMessagesDoFnFlatRow(BenchmarkState state, Blackhole bh) throws Exception {
    state.stubReceiver.bh = bh;
    state.flatConvertDoFn.processElement(
        state.flatProcessContext,
        state.options,
        state.flatElement,
        state.jodaTs(),
        state.stubReceiver);
  }

  @Benchmark
  public void convertMessagesDoFnRichRow(BenchmarkState state, Blackhole bh) throws Exception {
    state.stubReceiver.bh = bh;
    state.richConvertDoFn.processElement(
        state.richProcessContext,
        state.options,
        state.richElement,
        state.jodaTs(),
        state.stubReceiver);
  }

  @Benchmark
  public StorageApiWritePayload beamRowConverterFlatRow(BenchmarkState state) throws Exception {
    return state.flatConverter.toMessage(state.flatRow);
  }

  @Benchmark
  public StorageApiWritePayload beamRowConverterRichRow(BenchmarkState state) throws Exception {
    return state.richConverter.toMessage(state.richRow);
  }

  private static final class BlackholeMultiOutputReceiver implements DoFn.MultiOutputReceiver {
    Blackhole bh;
    private final DoFn.OutputReceiver<Object> receiver =
        new DoFn.OutputReceiver<Object>() {
          @Override
          public OutputBuilder<Object> builder(Object value) {
            throw new UnsupportedOperationException();
          }

          @Override
          public void output(Object output) {
            bh.consume(output);
          }

          @Override
          public void outputWithTimestamp(Object output, org.joda.time.Instant timestamp) {
            bh.consume(output);
          }
        };

    void consume(Object output) {
      bh.consume(output);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> DoFn.OutputReceiver<T> get(TupleTag<T> tag) {
      return (DoFn.OutputReceiver<T>) receiver;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> DoFn.OutputReceiver<Row> getRowReceiver(TupleTag<T> tag) {
      return (DoFn.OutputReceiver<Row>) (DoFn.OutputReceiver<?>) receiver;
    }
  }

  private static final class StubDynamicDestinations extends DynamicDestinations<Row, String> {
    private final String destination;

    StubDynamicDestinations(String destination) {
      this.destination = destination;
    }

    @Override
    public String getDestination(@Nullable ValueInSingleWindow<Row> element) {
      return destination;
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

  private static final class StubBigQueryServices implements BigQueryServices, Serializable {
    private static final DatasetService DATASET_SERVICE =
        (DatasetService)
            Proxy.newProxyInstance(
                DatasetService.class.getClassLoader(),
                new Class<?>[] {DatasetService.class},
                (proxy, method, args) -> null);

    private static final WriteStreamService WRITE_STREAM_SERVICE =
        (WriteStreamService)
            Proxy.newProxyInstance(
                WriteStreamService.class.getClassLoader(),
                new Class<?>[] {WriteStreamService.class},
                (proxy, method, args) -> null);

    @Override
    public JobService getJobService(BigQueryOptions bqOptions) {
      return null;
    }

    @Override
    public DatasetService getDatasetService(BigQueryOptions bqOptions) {
      return DATASET_SERVICE;
    }

    @Override
    public WriteStreamService getWriteStreamService(BigQueryOptions bqOptions) {
      return WRITE_STREAM_SERVICE;
    }

    @Override
    public StorageClient getStorageClient(BigQueryOptions bqOptions) {
      return null;
    }
  }
}
