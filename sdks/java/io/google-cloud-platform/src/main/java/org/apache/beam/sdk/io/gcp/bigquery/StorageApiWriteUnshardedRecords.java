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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutures;
import com.google.api.services.bigquery.model.TableConstraints;
import com.google.api.services.bigquery.model.TableRow;
import com.google.cloud.bigquery.storage.v1.AppendRowsRequest;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.cloud.bigquery.storage.v1.Exceptions;
import com.google.cloud.bigquery.storage.v1.ProtoRows;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.cloud.bigquery.storage.v1.WriteStream;
import com.google.common.base.MoreObjects;
import com.google.common.base.Predicates;
import com.google.common.base.Strings;
import com.google.common.base.Throwables;
import com.google.common.collect.Iterables;
import com.google.common.collect.Iterators;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.PeekingIterator;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import io.grpc.Status;
import java.io.IOException;
import java.io.Serializable;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServices.DatasetService;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServices.StreamAppendClient;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServices.WriteStreamService;
import org.apache.beam.sdk.io.gcp.bigquery.RetryManager.RetryType;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiDynamicDestinations.MessageConverter;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Lineage;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.util.BackOff;
import org.apache.beam.sdk.util.BackOffUtils;
import org.apache.beam.sdk.util.FluentBackoff;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.util.Sleeper;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.OutputBuilder;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TimestampedValue;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.WindowedValues;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Write records to the Storage API using a standard batch approach. PENDING streams are used, which
 * do not become visible until they are finalized and committed. Each input bundle to the DoFn
 * creates a stream per output table, appends all records in the bundle to the stream, and schedules
 * a finalize/commit operation at the end.
 */
@SuppressWarnings({"FutureReturnValueIgnored"})
public class StorageApiWriteUnshardedRecords<DestinationT, ElementT>
    extends PTransform<PCollection<KV<DestinationT, StorageApiWritePayload>>, PCollectionTuple> {
  private static final Logger LOG = LoggerFactory.getLogger(StorageApiWriteUnshardedRecords.class);

  private final StorageApiDynamicDestinations<ElementT, DestinationT> dynamicDestinations;
  private final BigQueryServices bqServices;
  private final TupleTag<BigQueryStorageApiInsertError> failedRowsTag;
  private final @Nullable TupleTag<TableRow> successfulRowsTag;
  private final Predicate<String> successfulRowsPredicate;
  private final TupleTag<KV<String, String>> finalizeTag = new TupleTag<>("finalizeTag");
  private final Coder<BigQueryStorageApiInsertError> failedRowsCoder;
  private final Coder<TableRow> successfulRowsCoder;
  private final boolean autoUpdateSchema;
  private final boolean ignoreUnknownValues;
  private final BigQueryIO.Write.CreateDisposition createDisposition;
  private final @Nullable String kmsKey;
  private final boolean usesCdc;
  private final AppendRowsRequest.MissingValueInterpretation defaultMissingValueInterpretation;
  private final @Nullable Map<String, String> bigLakeConfiguration;

  static final AppendClientCache<String> APPEND_CLIENTS =
      new AppendClientCache<>(Duration.standardMinutes(15));

  static void clearCache() {
    APPEND_CLIENTS.clear();
  }

  public StorageApiWriteUnshardedRecords(
      StorageApiDynamicDestinations<ElementT, DestinationT> dynamicDestinations,
      BigQueryServices bqServices,
      TupleTag<BigQueryStorageApiInsertError> failedRowsTag,
      @Nullable TupleTag<TableRow> successfulRowsTag,
      Predicate<String> successfulRowsPredicate,
      Coder<BigQueryStorageApiInsertError> failedRowsCoder,
      Coder<TableRow> successfulRowsCoder,
      boolean autoUpdateSchema,
      @Nullable Duration autoUpdateSchemaStrictTimeout,
      boolean ignoreUnknownValues,
      BigQueryIO.Write.CreateDisposition createDisposition,
      @Nullable String kmsKey,
      boolean usesCdc,
      AppendRowsRequest.MissingValueInterpretation defaultMissingValueInterpretation,
      @Nullable Map<String, String> bigLakeConfiguration) {
    this.dynamicDestinations = dynamicDestinations;
    this.bqServices = bqServices;
    this.failedRowsTag = failedRowsTag;
    this.successfulRowsTag = successfulRowsTag;
    this.successfulRowsPredicate = successfulRowsPredicate;
    this.failedRowsCoder = failedRowsCoder;
    this.successfulRowsCoder = successfulRowsCoder;
    this.autoUpdateSchema = autoUpdateSchema;
    checkState(autoUpdateSchemaStrictTimeout == null, "Not supported in this configuration");
    this.ignoreUnknownValues = ignoreUnknownValues;
    this.createDisposition = createDisposition;
    this.kmsKey = kmsKey;
    this.usesCdc = usesCdc;
    this.defaultMissingValueInterpretation = defaultMissingValueInterpretation;
    this.bigLakeConfiguration = bigLakeConfiguration;
  }

  @Override
  public PCollectionTuple expand(PCollection<KV<DestinationT, StorageApiWritePayload>> input) {
    String operationName = input.getName() + "/" + getName();
    BigQueryOptions options = input.getPipeline().getOptions().as(BigQueryOptions.class);
    com.google.common.base.Preconditions.checkArgument(
        !options.getUseStorageApiConnectionPool(),
        "useStorageApiConnectionPool only supported " + "when using STORAGE_API_AT_LEAST_ONCE");
    TupleTagList tupleTagList = TupleTagList.of(failedRowsTag);
    if (successfulRowsTag != null) {
      tupleTagList = tupleTagList.and(successfulRowsTag);
    }

    PCollectionTuple writeResults =
        input.apply(
            "Write Records",
            ParDo.of(
                    new WriteRecordsDoFn<>(
                        new WriteRecordsDoFnImpl<>(
                            operationName,
                            dynamicDestinations,
                            bqServices,
                            false,
                            options.getStorageApiAppendThresholdBytes(),
                            options.getStorageApiAppendThresholdRecordCount(),
                            options.getNumStorageWriteApiStreamAppendClients(),
                            finalizeTag,
                            failedRowsTag,
                            successfulRowsTag,
                            successfulRowsPredicate,
                            autoUpdateSchema,
                            null,
                            null,
                            ignoreUnknownValues,
                            createDisposition,
                            kmsKey,
                            usesCdc,
                            defaultMissingValueInterpretation,
                            options.getStorageWriteApiMaxRetries(),
                            bigLakeConfiguration,
                            options.getStorageApiMismatchLocalRetryTimeMilliSec())))
                .withOutputTags(finalizeTag, tupleTagList)
                .withSideInputs(dynamicDestinations.getSideInputs()));

    writeResults
        .get(finalizeTag)
        .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()))
        // Calling Reshuffle makes the output stable - once this completes, the append operations
        // will not retry.
        // TODO(reuvenlax): This should use RequiresStableInput instead.
        .apply("Reshuffle", Reshuffle.of())
        .apply("Finalize writes", ParDo.of(new StorageApiFinalizeWritesDoFn(bqServices)));
    writeResults.get(failedRowsTag).setCoder(failedRowsCoder);
    if (successfulRowsTag != null) {
      writeResults.get(successfulRowsTag).setCoder(successfulRowsCoder);
    }
    return writeResults;
  }

  static class WriteRecordsDoFn<DestinationT extends @NonNull Object, ElementT>
      extends DoFn<KV<DestinationT, StorageApiWritePayload>, KV<String, String>> {
    WriteRecordsDoFnImpl<DestinationT, ElementT> writeRecordsDoFnImpl;

    WriteRecordsDoFn(WriteRecordsDoFnImpl<DestinationT, ElementT> writeRecordsDoFnImpl) {
      this.writeRecordsDoFnImpl = writeRecordsDoFnImpl;
    }

    @StartBundle
    public void startBundle() throws IOException {
      writeRecordsDoFnImpl.startBundle();
    }

    @FinishBundle
    public void finishBundle(final FinishBundleContext context) throws Exception {
      OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver =
          value ->
              WindowedValues.<BigQueryStorageApiInsertError>builder()
                  .setValue(value)
                  .setTimestamp(GlobalWindow.INSTANCE.maxTimestamp())
                  .setWindow(GlobalWindow.INSTANCE)
                  .setPaneInfo(PaneInfo.NO_FIRING)
                  .setReceiver(
                      windowedValue -> {
                        for (BoundedWindow window : windowedValue.getWindows()) {
                          context.output(
                              writeRecordsDoFnImpl.failedRowsTag,
                              windowedValue.getValue(),
                              windowedValue.getTimestamp(),
                              window);
                        }
                      });

      OutputReceiver<TableRow> successfulRowsReceiver = null;
      if (writeRecordsDoFnImpl.successfulRowsTag != null) {
        successfulRowsReceiver =
            makeSuccessfulRowsReceiver(context, writeRecordsDoFnImpl.successfulRowsTag);
      }

      OutputReceiver<KV<String, String>> finalizeOutputRecever =
          value ->
              WindowedValues.<KV<String, String>>builder()
                  .setValue(value)
                  .setTimestamp(GlobalWindow.INSTANCE.maxTimestamp())
                  .setWindow(GlobalWindow.INSTANCE)
                  .setPaneInfo(PaneInfo.NO_FIRING)
                  .setReceiver(
                      windowedValue -> {
                        for (BoundedWindow window : windowedValue.getWindows()) {
                          context.output(
                              writeRecordsDoFnImpl.finalizeTag,
                              windowedValue.getValue(),
                              windowedValue.getTimestamp(),
                              window);
                        }
                      });
      Iterable<KV<DestinationT, StoragePayloadWithDeadline>> mismatchedRows =
          writeRecordsDoFnImpl.finishBundle(
              failedRowsReceiver,
              successfulRowsReceiver,
              finalizeOutputRecever,
              org.joda.time.Instant.now());
      if (!Iterables.isEmpty(mismatchedRows)) {
        mismatchedRows.forEach(
            m -> {
              org.joda.time.Instant ts =
                  MoreObjects.firstNonNull(
                      m.getValue().getStoragePayload().getTimestamp(),
                      GlobalWindow.INSTANCE.maxTimestamp());
              context.output(
                  Preconditions.checkStateNotNull(writeRecordsDoFnImpl.mismatchedRowsTag),
                  m,
                  ts,
                  GlobalWindow.INSTANCE);
            });
      }
    }

    private OutputReceiver<TableRow> makeSuccessfulRowsReceiver(
        FinishBundleContext context, TupleTag<TableRow> successfulRowsTag) {
      return new OutputReceiver<TableRow>() {
        @Override
        public OutputBuilder<TableRow> builder(TableRow value) {
          return WindowedValues.<TableRow>builder()
              .setValue(value)
              .setTimestamp(GlobalWindow.INSTANCE.maxTimestamp())
              .setWindow(GlobalWindow.INSTANCE)
              .setPaneInfo(PaneInfo.NO_FIRING)
              .setReceiver(
                  windowedValue -> {
                    for (BoundedWindow window : windowedValue.getWindows()) {
                      context.output(
                          successfulRowsTag,
                          windowedValue.getValue(),
                          windowedValue.getTimestamp(),
                          window);
                    }
                  });
        }
      };
    }

    @ProcessElement
    public void process(
        ProcessContext c,
        PipelineOptions pipelineOptions,
        @Element KV<DestinationT, StorageApiWritePayload> element,
        @Timestamp org.joda.time.Instant elementTs,
        MultiOutputReceiver o)
        throws Exception {
      writeRecordsDoFnImpl.dynamicDestinations.setSideInputAccessorFromProcessContext(c);
      org.joda.time.@Nullable Instant startTimeForLocalRetry = null;
      org.joda.time.Instant targetDeadline = BoundedWindow.TIMESTAMP_MAX_VALUE;
      org.joda.time.@Nullable Duration strictTimeout =
          writeRecordsDoFnImpl.autoUpdateSchemaStrictTimeout;
      if (strictTimeout != null) {
        startTimeForLocalRetry = org.joda.time.Instant.now();
        // TODO: Once the processing-time clock is accessible in @OnWindowExpiration, compute
        // targetDeadline using the processing-time clock instead of Instant.now() so it matches
        // Timer.getCurrentRelativeTime() in TestStream.
        targetDeadline = startTimeForLocalRetry.plus(strictTimeout);
      }

      Iterable<KV<DestinationT, StoragePayloadWithDeadline>> mismatchedRows =
          writeRecordsDoFnImpl.processElement(
              pipelineOptions,
              KV.of(
                  element.getKey(),
                  StoragePayloadWithDeadline.of(element.getValue(), targetDeadline)),
              startTimeForLocalRetry,
              o);
      if (!Iterables.isEmpty(mismatchedRows)) {
        final OutputReceiver<KV<DestinationT, StoragePayloadWithDeadline>> mismatchedReceiver =
            o.get(Preconditions.checkStateNotNull(writeRecordsDoFnImpl.mismatchedRowsTag));
        mismatchedRows.forEach(
            m -> {
              org.joda.time.Instant ts =
                  MoreObjects.firstNonNull(
                      m.getValue().getStoragePayload().getTimestamp(), elementTs);
              mismatchedReceiver.outputWithTimestamp(m, ts);
            });
      }
    }

    @Teardown
    public void teardown() {
      writeRecordsDoFnImpl.teardown();
    }

    @Override
    public Duration getAllowedTimestampSkew() {
      return Duration.millis(BoundedWindow.TIMESTAMP_MAX_VALUE.getMillis());
    }
  }

  static class WriteRecordsDoFnImpl<DestinationT extends @NonNull Object, ElementT>
      implements Serializable {
    private final Counter forcedFlushes = Metrics.counter(WriteRecordsDoFn.class, "forcedFlushes");
    private final TupleTag<KV<String, String>> finalizeTag;
    private final TupleTag<BigQueryStorageApiInsertError> failedRowsTag;
    private final @Nullable TupleTag<TableRow> successfulRowsTag;

    private final Predicate<String> successfulRowsPredicate;
    private final boolean autoUpdateSchema;
    private final @Nullable Duration autoUpdateSchemaStrictTimeout;
    private final @Nullable TupleTag<KV<DestinationT, StoragePayloadWithDeadline>>
        mismatchedRowsTag;
    private final boolean ignoreUnknownValues;
    private final BigQueryIO.Write.CreateDisposition createDisposition;
    private final @Nullable String kmsKey;
    final boolean usesCdc;
    private final AppendRowsRequest.MissingValueInterpretation defaultMissingValueInterpretation;

    static class AppendRowsContext extends RetryManager.Operation.Context<AppendRowsResponse> {
      long offset;
      ProtoRows protoRows;
      List<org.joda.time.Instant> timestamps;
      List<@Nullable TableRow> failsafeTableRows;
      final long payloadBytes;

      int failureCount;

      public AppendRowsContext(
          long offset,
          ProtoRows protoRows,
          List<org.joda.time.Instant> timestamps,
          List<@Nullable TableRow> failsafeTableRows,
          long payloadBytes) {
        this.offset = offset;
        this.protoRows = protoRows;
        this.timestamps = timestamps;
        this.failureCount = 0;
        this.failsafeTableRows = failsafeTableRows;
        this.payloadBytes = payloadBytes;
      }
    }

    class DestinationState {
      private final DestinationT destination;
      private final TableDestination tableDestination;
      private final String tableUrn;
      private final String shortTableUrn;
      private String streamName = "";
      private @Nullable AppendClientInfo appendClientInfo = null;
      private long currentOffset = 0;
      private List<StoragePayloadWithDeadline> pendingMessages;
      private transient @Nullable WriteStreamService maybeWriteStreamService;
      private final Counter recordsAppended =
          Metrics.counter(WriteRecordsDoFn.class, "recordsAppended");
      private final Counter appendFailures =
          Metrics.counter(WriteRecordsDoFn.class, "appendFailures");
      private final Distribution inflightWaitSecondsDistribution =
          Metrics.distribution(WriteRecordsDoFn.class, "streamWriterWaitSeconds");
      private final Counter rowsSentToFailedRowsCollection =
          Metrics.counter(
              StorageApiWritesShardedRecords.WriteRecordsDoFn.class,
              "rowsSentToFailedRowsCollection");
      private final Callable<Boolean> tryCreateTable;

      private final boolean useDefaultStream;
      private final MessageConverter<ElementT> messageConverter;
      private Instant nextCacheTickle = Instant.MAX;
      private final int clientNumber;
      private final boolean usingMultiplexing;
      private final long maxRequestSize;

      private final boolean includeCdcColumns;
      private final SchemaChangeDetectorHelper schemaChangeDetectorHelper;
      private @Nullable RetryManager<AppendRowsResponse, AppendRowsContext> pipelinedRetryManager;
      private long inFlightBytes = 0L;

      public DestinationState(
          DestinationT destination,
          TableDestination tableDestination,
          String tableUrn,
          String shortTableUrn,
          MessageConverter<ElementT> messageConverter,
          WriteStreamService writeStreamService,
          boolean useDefaultStream,
          int streamAppendClientCount,
          boolean usingMultiplexing,
          long maxRequestSize,
          Callable<Boolean> tryCreateTable,
          boolean includeCdcColumns)
          throws Exception {
        this.destination = destination;
        this.tableDestination = tableDestination;
        this.tableUrn = tableUrn;
        this.shortTableUrn = shortTableUrn;
        this.pendingMessages = Lists.newArrayList();
        this.maybeWriteStreamService = writeStreamService;
        this.useDefaultStream = useDefaultStream;
        this.messageConverter = messageConverter;
        this.clientNumber = new Random().nextInt(streamAppendClientCount);
        this.usingMultiplexing = usingMultiplexing;
        this.maxRequestSize = maxRequestSize;
        this.tryCreateTable = tryCreateTable;
        this.includeCdcColumns = includeCdcColumns;
        if (includeCdcColumns) {
          checkState(useDefaultStream);
        }
        this.schemaChangeDetectorHelper =
            new SchemaChangeDetectorHelper(
                autoUpdateSchema,
                ignoreUnknownValues,
                tableDestination.getTableReference(),
                autoUpdateSchemaStrictTimeout != null);
      }

      public TableDestination getTableDestination() {
        return tableDestination;
      }

      void teardown() {
        maybeTickleCache();
        // if this is a PENDING stream, we won't be using it again after cleaning up this
        // destination state, so clear it from the cache
        invalidateAppendClient(!useDefaultStream);
      }

      String getDefaultStreamName() {
        return WriteRecordsDoFnImpl.this.getDefaultStreamName(tableUrn);
      }

      String getStreamAppendClientCacheEntryKey() {
        return useDefaultStream
            ? getDefaultStreamAppendClientCacheEntryKey(tableUrn, clientNumber, includeCdcColumns)
            : this.streamName;
      }

      String getOrCreateStreamName() throws Exception {
        if (Strings.isNullOrEmpty(this.streamName)) {
          CreateTableHelpers.createTableWrapper(
              () -> {
                if (!useDefaultStream) {
                  this.streamName =
                      Preconditions.checkStateNotNull(maybeWriteStreamService)
                          .createWriteStream(tableUrn, WriteStream.Type.PENDING)
                          .getName();
                  this.currentOffset = 0;
                } else {
                  this.streamName = getDefaultStreamName();
                }
                return null;
              },
              tryCreateTable);
        }
        return this.streamName;
      }

      AppendClientInfo generateClient(@Nullable TableSchema updatedSchema) throws Exception {
        SchemaAndDescriptor schemaAndDescriptor = getCurrentTableSchema(updatedSchema);

        AtomicReference<AppendClientInfo> appendClientInfo =
            new AtomicReference<>(
                AppendClientInfo.of(
                    schemaAndDescriptor.tableSchema,
                    schemaAndDescriptor.descriptor,
                    AutoCloseable::close));

        CreateTableHelpers.createTableWrapper(
            () -> {
              appendClientInfo.set(
                  appendClientInfo
                      .get()
                      .withAppendClient(
                          Preconditions.checkStateNotNull(maybeWriteStreamService),
                          () -> streamName,
                          usingMultiplexing,
                          defaultMissingValueInterpretation));
              Preconditions.checkStateNotNull(appendClientInfo.get().getStreamAppendClient());
              return null;
            },
            tryCreateTable);
        return appendClientInfo.get();
      }

      private class SchemaAndDescriptor {
        private final TableSchema tableSchema;
        private final DescriptorProtos.DescriptorProto descriptor;

        private SchemaAndDescriptor(
            TableSchema tableSchema, DescriptorProtos.DescriptorProto descriptor) {
          this.tableSchema = tableSchema;
          this.descriptor = descriptor;
        }
      }

      private SchemaAndDescriptor getCurrentTableSchema(@Nullable TableSchema updatedSchema)
          throws Exception {
        if (updatedSchema != null) {
          return new SchemaAndDescriptor(
              updatedSchema,
              TableRowToStorageApiProto.descriptorSchemaFromTableSchema(
                  updatedSchema, true, includeCdcColumns));
        }

        AtomicReference<TableSchema> currentSchema =
            new AtomicReference<>(messageConverter.getTableSchema());
        AtomicBoolean updated = new AtomicBoolean();
        CreateTableHelpers.createTableWrapper(
            () -> {
              Optional<TableSchema> newSchema =
                  schemaChangeDetectorHelper.checkUpdatedSchema(
                      messageConverter.getTableSchema(),
                      streamName,
                      Preconditions.checkStateNotNull(maybeWriteStreamService));
              if (newSchema.isPresent()) {
                currentSchema.set(newSchema.get());
                updated.set(true);
                LOG.debug("Fetched updated schema for table {}:\n\t{}", tableUrn, newSchema.get());
              }
              return null;
            },
            tryCreateTable);
        // Note: While it may appear that these two branches are the same, it's important to return
        // the actual
        // initial descriptor if the schema has not changed. Simply converting the schema back into
        // a descriptor isn't
        // the same, and would break the direct-from-proto ingestion path.
        DescriptorProtos.DescriptorProto descriptor =
            updated.get()
                ? TableRowToStorageApiProto.descriptorSchemaFromTableSchema(
                    currentSchema.get(), true, includeCdcColumns)
                : messageConverter.getDescriptor(includeCdcColumns);
        return new SchemaAndDescriptor(currentSchema.get(), descriptor);
      }

      AppendClientInfo getAppendClientInfo(
          boolean lookupCache, final @Nullable TableSchema updatedSchema) {
        try {
          if (this.appendClientInfo == null) {
            getOrCreateStreamName();
            this.appendClientInfo =
                lookupCache
                    ? APPEND_CLIENTS.getAndPin(
                        getStreamAppendClientCacheEntryKey(), () -> generateClient(updatedSchema))
                    : APPEND_CLIENTS.refreshObjectAndPin(
                        getStreamAppendClientCacheEntryKey(), () -> generateClient(updatedSchema));
          }
          nextCacheTickle = Instant.now().plus(java.time.Duration.ofMinutes(1));
          return Preconditions.checkStateNotNull(appendClientInfo);
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      }

      void maybeTickleCache() {
        if (appendClientInfo != null && Instant.now().isAfter(nextCacheTickle)) {
          APPEND_CLIENTS.tickle(getStreamAppendClientCacheEntryKey());
          nextCacheTickle = Instant.now().plus(java.time.Duration.ofMinutes(1));
        }
      }

      void invalidateAppendClient(boolean invalidateCache) {
        if (this.appendClientInfo != null) {
          // Unpin in a different thread, as it may execute a blocking close.
          StreamAppendClient client = appendClientInfo.getStreamAppendClient();
          if (client != null) {
            APPEND_CLIENTS.unpinAsync(Preconditions.checkStateNotNull(this.appendClientInfo));
          }
          if (invalidateCache) {
            APPEND_CLIENTS.invalidate(
                getStreamAppendClientCacheEntryKey(),
                Preconditions.checkStateNotNull(this.appendClientInfo));
          }
          this.appendClientInfo = null;
        }
      }

      void writeFailedRows(
          Iterable<StoragePayloadWithDeadline> failedRows,
          String msg,
          String statusMetric,
          org.joda.time.Instant defaultTs,
          DoFn.OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver)
          throws IOException {

        for (StoragePayloadWithDeadline mismatchedRow : failedRows) {
          TableRow failedRow = mismatchedRow.getStoragePayload().getFailsafeTableRow();
          if (failedRow == null) {
            AppendClientInfo aci = getAppendClientInfo(true, null);
            failedRow =
                aci.toTableRow(
                    ByteString.copyFrom(mismatchedRow.getStoragePayload().getPayload()),
                    Predicates.alwaysTrue());
          }
          BigQueryStorageApiInsertError error =
              new BigQueryStorageApiInsertError(
                  failedRow, msg, tableDestination.getTableReference());
          org.joda.time.Instant ts =
              MoreObjects.firstNonNull(mismatchedRow.getStoragePayload().getTimestamp(), defaultTs);
          failedRowsReceiver.outputWithTimestamp(error, ts);
          rowsSentToFailedRowsCollection.inc();
          BigQuerySinkMetrics.appendRowsRowStatusCounter(
                  BigQuerySinkMetrics.RowStatus.FAILED,
                  statusMetric,
                  tableDestination.getShortTableUrn())
              .inc(1);
        }
      }

      void addMessage(StoragePayloadWithDeadline payload) throws Exception {
        if ((pendingMessages.size() & 4095) == 0) {
          maybeTickleCache();
        }
        pendingMessages.add(payload);
      }

      RetryManager<AppendRowsResponse, AppendRowsContext> getOrCreatePipelinedRetryManager() {
        if (pipelinedRetryManager == null) {
          pipelinedRetryManager =
              new RetryManager<>(
                  Duration.standardSeconds(1),
                  Duration.standardSeconds(20),
                  maxRetries,
                  BigQuerySinkMetrics.throttledTimeCounter(
                      BigQuerySinkMetrics.RpcMethod.APPEND_ROWS));
        }
        return pipelinedRetryManager;
      }

      long flush(
          RetryManager<AppendRowsResponse, AppendRowsContext> retryManager,
          org.joda.time.@Nullable Instant startTimeForLocalRetry,
          DoFn.OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver,
          DoFn.@Nullable OutputReceiver<TableRow> successfulRowsReceiver,
          BiConsumer<DestinationT, StoragePayloadWithDeadline> bufferMismatchedRow)
          throws Exception {
        return flush(
            retryManager,
            startTimeForLocalRetry,
            failedRowsReceiver,
            successfulRowsReceiver,
            bufferMismatchedRow,
            false);
      }

      long flush(
          RetryManager<AppendRowsResponse, AppendRowsContext> retryManager,
          org.joda.time.@Nullable Instant startTimeForLocalRetry,
          DoFn.OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver,
          DoFn.@Nullable OutputReceiver<TableRow> successfulRowsReceiver,
          BiConsumer<DestinationT, StoragePayloadWithDeadline> bufferMismatchedRow,
          boolean runImmediately)
          throws Exception {
        if (pendingMessages.isEmpty()) {
          return 0;
        }

        boolean schemaMismatchSeen;
        BackOff backoff =
            FluentBackoff.DEFAULT
                .withInitialBackoff(Duration.standardSeconds(1))
                .withMaxBackoff(Duration.standardMinutes(1))
                .withMaxRetries(500)
                .withThrottledTimeCounter(
                    BigQuerySinkMetrics.throttledTimeCounter(
                        BigQuerySinkMetrics.RpcMethod.OPEN_WRITE_STREAM))
                .backoff();

        final Duration initialMismatchRetryTime =
            Duration.millis(WriteRecordsDoFnImpl.this.initialMismatchRetryTimeMilliSec);

        AppendRowsPacket rowsToProcess;
        Iterable<StoragePayloadWithDeadline> payloadsToIterate = pendingMessages;
        do {
          final AppendRowsPacket processingRows =
              buildInserts(payloadsToIterate, failedRowsReceiver);
          rowsToProcess = processingRows;

          schemaMismatchSeen = !processingRows.getSchemaMismatchedRows().isEmpty();
          if (schemaMismatchSeen) {
            if (autoUpdateSchemaStrictTimeout != null) {
              if (startTimeForLocalRetry == null
                  || !startTimeForLocalRetry
                      .plus(initialMismatchRetryTime)
                      .isAfter(org.joda.time.Instant.now())) {
                // Local retry time has expired! Pull out the mismatched rows so that we can buffer
                // them for later retrying.
                // Buffer those rows.
                processingRows
                    .getSchemaMismatchedRows()
                    .forEach(row -> bufferMismatchedRow.accept(destination, row));

                // Process the good rows!
                rowsToProcess = processingRows.getSchemaMatchedRowsOnly();
                checkState(rowsToProcess.getSchemaMismatchedRows().isEmpty());
                break;
              }
            }

            LOG.info("Schema out of date: refreshing table schema for {}.", tableUrn);
            // Refresh our view of the schema and try again..
            this.messageConverter.updateSchemaFromTable();
            invalidateAppendClient(true);
            this.appendClientInfo =
                Preconditions.checkStateNotNull(
                    getAppendClientInfo(
                        false, null /* read updated schema from messageConverter */));
          }
        } while (schemaMismatchSeen && BackOffUtils.next(Sleeper.DEFAULT, backoff));

        pendingMessages.clear();

        if (rowsToProcess.getProtoRows().getSerializedRowsCount() == 0) {
          // All rows either failed or were buffered with schema mismatches.
          return 0;
        }

        // Handle the case where the request is too large.
        if (rowsToProcess.getProtoRows().getSerializedSize() >= maxRequestSize) {
          if (rowsToProcess.getProtoRows().getSerializedRowsCount() > 1) {
            // TODO(reuvenlax): Is it worth trying to handle this case by splitting the protoRows?
            // Given that we split
            // the ProtoRows iterable at 2MB and the max request size is 10MB, this scenario seems
            // nearly impossible.
            LOG.error(
                "A request containing more than one row is over the request size limit of {}. "
                    + "This is unexpected. All rows in the request will be sent to the failed-rows PCollection.",
                maxRequestSize);
          }
          for (int i = 0; i < rowsToProcess.getProtoRows().getSerializedRowsCount(); ++i) {
            @Nullable TableRow failedRow = rowsToProcess.getFailsafeTableRows().get(i);
            if (failedRow == null) {
              ByteString rowBytes = rowsToProcess.getProtoRows().getSerializedRows(i);
              AppendClientInfo aci = getAppendClientInfo(true, null);
              failedRow = aci.toTableRow(rowBytes, successfulRowsPredicate);
            }
            org.joda.time.Instant timestamp = rowsToProcess.getTimestamps().get(i);
            failedRowsReceiver.outputWithTimestamp(
                new BigQueryStorageApiInsertError(
                    failedRow,
                    "Row payload too large. Maximum size " + maxRequestSize,
                    tableDestination.getTableReference()),
                timestamp);
          }
          int numRowsFailed = rowsToProcess.getProtoRows().getSerializedRowsCount();
          BigQuerySinkMetrics.appendRowsRowStatusCounter(
                  BigQuerySinkMetrics.RowStatus.FAILED,
                  BigQuerySinkMetrics.PAYLOAD_TOO_LARGE,
                  shortTableUrn)
              .inc(numRowsFailed);
          rowsSentToFailedRowsCollection.inc(numRowsFailed);
          return 0;
        }

        long offset = -1;
        if (!this.useDefaultStream) {
          getOrCreateStreamName(); // Force creation of the stream before we get offsets.
          offset = this.currentOffset;
          this.currentOffset += rowsToProcess.getProtoRows().getSerializedRowsCount();
        }
        long payloadBytes = rowsToProcess.getProtoRows().getSerializedSize();
        AppendRowsContext appendRowsContext =
            new AppendRowsContext(
                offset,
                rowsToProcess.getProtoRows(),
                rowsToProcess.getTimestamps(),
                rowsToProcess.getFailsafeTableRows(),
                payloadBytes);
        if (runImmediately) {
          this.inFlightBytes += payloadBytes;
        }

        RetryManager.Operation<AppendRowsResponse, AppendRowsContext> op =
            new RetryManager.Operation<>(
                c -> {
                  if (c.protoRows.getSerializedRowsCount() == 0) {
                    // This might happen if all rows in a batch failed and were sent to the
                    // failed-rows PCollection.
                    return ApiFutures.immediateFuture(AppendRowsResponse.newBuilder().build());
                  }
                  try {
                    StreamAppendClient writeStream =
                        Preconditions.checkStateNotNull(
                            getAppendClientInfo(true, null).getStreamAppendClient());
                    ApiFuture<AppendRowsResponse> response =
                        writeStream.appendRows(c.offset, c.protoRows);
                    inflightWaitSecondsDistribution.update(writeStream.getInflightWaitSeconds());
                    if (!usingMultiplexing) {
                      if (writeStream.getInflightWaitSeconds() > 5) {
                        LOG.warn(
                            "Storage Api write delay more than {} seconds.",
                            writeStream.getInflightWaitSeconds());
                      }
                    }
                    return response;
                  } catch (Exception e) {
                    return ApiFutures.immediateFailedFuture(e);
                  }
                },
                contexts -> {
                  DoFn.OutputReceiver<BigQueryStorageApiInsertError> activeFailedReceiver =
                      activeFailedRowsReceiver != null
                          ? activeFailedRowsReceiver
                          : failedRowsReceiver;
                  AppendRowsContext failedContext =
                      Preconditions.checkStateNotNull(Iterables.getFirst(contexts, null));
                  BigQuerySinkMetrics.reportFailedRPCMetrics(
                      failedContext, BigQuerySinkMetrics.RpcMethod.APPEND_ROWS, shortTableUrn);
                  String errorCode =
                      BigQuerySinkMetrics.throwableToGRPCCodeString(failedContext.getError());

                  if (failedContext.getError() != null
                      && failedContext.getError() instanceof Exceptions.AppendSerializationError) {
                    Exceptions.AppendSerializationError error =
                        Preconditions.checkStateNotNull(
                            (Exceptions.AppendSerializationError) failedContext.getError());

                    Set<Integer> failedRowIndices = error.getRowIndexToErrorMessage().keySet();
                    for (int failedIndex : failedRowIndices) {
                      // Convert the message to a TableRow and send it to the failedRows collection.
                      BigQueryStorageApiInsertError element = null;
                      org.joda.time.Instant timestamp = failedContext.timestamps.get(failedIndex);
                      try {
                        TableRow failedRow = failedContext.failsafeTableRows.get(failedIndex);
                        if (failedRow == null) {
                          ByteString protoBytes =
                              failedContext.protoRows.getSerializedRows(failedIndex);
                          AppendClientInfo aci =
                              Preconditions.checkStateNotNull(this.appendClientInfo);
                          failedRow = aci.toTableRow(protoBytes, Predicates.alwaysTrue());
                        }
                        element =
                            new BigQueryStorageApiInsertError(
                                failedRow,
                                error.getRowIndexToErrorMessage().get(failedIndex),
                                tableDestination.getTableReference());
                      } catch (Exception e) {
                        LOG.error(
                            "Failed to insert row and could not parse the result! Insert error: {}.",
                            error.getRowIndexToErrorMessage().get(failedIndex),
                            e);
                      }
                      // output outside try {} clause to avoid suppress downstream Exception
                      if (element != null) {
                        activeFailedReceiver.outputWithTimestamp(element, timestamp);
                      }
                    }
                    int numRowsFailed = failedRowIndices.size();
                    rowsSentToFailedRowsCollection.inc(numRowsFailed);
                    BigQuerySinkMetrics.appendRowsRowStatusCounter(
                            BigQuerySinkMetrics.RowStatus.FAILED, errorCode, shortTableUrn)
                        .inc(numRowsFailed);

                    // Remove the failed row from the payload, so we retry the batch without the
                    // failed rows.
                    ProtoRows.Builder retryRows = ProtoRows.newBuilder();
                    List<org.joda.time.Instant> retryTimestamps = Lists.newArrayList();
                    List<@Nullable TableRow> retryFailsafeTableRows = Lists.newArrayList();
                    for (int i = 0; i < failedContext.protoRows.getSerializedRowsCount(); ++i) {
                      if (!failedRowIndices.contains(i)) {
                        ByteString rowBytes = failedContext.protoRows.getSerializedRows(i);
                        retryRows.addSerializedRows(rowBytes);
                        retryTimestamps.add(failedContext.timestamps.get(i));
                        retryFailsafeTableRows.add(failedContext.failsafeTableRows.get(i));
                      }
                    }
                    failedContext.protoRows = retryRows.build();
                    failedContext.timestamps = retryTimestamps;
                    failedContext.failsafeTableRows = retryFailsafeTableRows;
                    int numRowsRetried = failedContext.protoRows.getSerializedRowsCount();
                    BigQuerySinkMetrics.appendRowsRowStatusCounter(
                            BigQuerySinkMetrics.RowStatus.RETRIED, errorCode, shortTableUrn)
                        .inc(numRowsRetried);

                    if (!this.useDefaultStream) {
                      // Since we removed rows, we need to update the insert offsets for all
                      // remaining rows.
                      long newOffset = failedContext.offset;
                      for (AppendRowsContext context : contexts) {
                        context.offset = newOffset;
                        newOffset += context.protoRows.getSerializedRowsCount();
                      }
                      this.currentOffset = newOffset;
                    }
                    return RetryType.RETRY_ALL_OPERATIONS;
                  }

                  LOG.warn(
                      "Append to stream {} by client #{} failed with error, operations will be retried.\n{}",
                      streamName,
                      clientNumber,
                      retrieveErrorDetails(contexts));
                  failedContext.failureCount += 1;

                  boolean quotaError = false;
                  Throwable error = failedContext.getError();
                  Status.Code statusCode = Status.Code.OK;
                  if (error != null) {
                    statusCode = Status.fromThrowable(error).getCode();
                    quotaError = statusCode.equals(Status.Code.RESOURCE_EXHAUSTED);
                  }

                  // Schema mismatched exceptions can happen if the table was recently updated.
                  // Since vortex caches schemas we might see the new schema before vortex does.
                  Exceptions.@Nullable StorageException storageException = null;
                  if (error instanceof Exceptions.StorageException) {
                    storageException = (Exceptions.StorageException) error;
                  } else if (error != null) {
                    Optional<Throwable> handledCause =
                        Throwables.getCausalChain(error).stream()
                            .filter(cause -> cause instanceof Exceptions.StorageException)
                            .findAny();
                    if (handledCause.isPresent()) {
                      storageException = (Exceptions.StorageException) handledCause.get();
                    } else {
                      storageException = Exceptions.toStorageException(error);
                    }
                  }
                  boolean schemaMismatchError =
                      (storageException instanceof Exceptions.SchemaMismatchedException);
                  if (!schemaMismatchError && error != null) {
                    Status status = Status.fromThrowable(error);
                    if (status.getCode() == Status.Code.INVALID_ARGUMENT) {
                      String description = status.getDescription();
                      schemaMismatchError =
                          description != null
                              && (description.contains("incompatible fields")
                                  || description.contains(
                                      "Input schema has more fields than BigQuery schema"));
                    }
                  }
                  if (schemaMismatchError) {
                    LOG.info(
                        "Vortex failed stream open due to incompatible fields. This is likely because the Bigtable "
                            + "schema was recently updated and Vortex hasn't noticed yet, so retrying. error {}",
                        Preconditions.checkStateNotNull(error).toString());
                  }

                  int allowedRetry;

                  if (!quotaError) {
                    invalidateAppendClient(true);
                    allowedRetry = schemaMismatchError ? 35 : 5;
                  } else {
                    allowedRetry = 35;
                  }

                  if (failedContext.failureCount > allowedRetry) {
                    String errorMessage =
                        String.format(
                            "More than %d attempts to call AppendRows failed. Last encountered error: %s",
                            allowedRetry, error != null ? error.toString() : "unknown");
                    if (statusCode == Status.Code.PERMISSION_DENIED
                        || statusCode == Status.Code.NOT_FOUND) {
                      errorMessage +=
                          ". Please check if the destination table exists and if the service account has the "
                              + "bigquery.tables.updateData permission.";
                    }
                    throw new RuntimeException(errorMessage, error);
                  }

                  boolean isOffsetError =
                      storageException instanceof Exceptions.OffsetOutOfRange
                          || storageException instanceof Exceptions.OffsetAlreadyExists;
                  if (isOffsetError
                      || statusCode == Status.Code.OUT_OF_RANGE
                      || statusCode == Status.Code.ALREADY_EXISTS) {
                    if (isOffsetError && !this.useDefaultStream && failedContext.offset >= 0) {
                      throw new RuntimeException(
                          String.format(
                              "Append to stream %s failed with invalid offset of %d. Error: %s",
                              this.streamName,
                              failedContext.offset,
                              error != null ? error.toString() : "unknown"),
                          error);
                    }
                    throw new RuntimeException(
                        String.format(
                            "Append to stream %s failed with Status Code %s. Error: %s",
                            this.streamName,
                            statusCode,
                            error != null ? error.toString() : "unknown"),
                        error);
                  }

                  boolean streamWriterClosed =
                      error instanceof Exceptions.StreamWriterClosedException;
                  boolean hasPersistentErrors =
                      failedContext.getError() instanceof Exceptions.StreamFinalizedException
                          || statusCode.equals(Status.Code.INVALID_ARGUMENT)
                          || (!this.useDefaultStream && statusCode.equals(Status.Code.NOT_FOUND))
                          || (statusCode.equals(Status.Code.FAILED_PRECONDITION)
                              && !streamWriterClosed);
                  hasPersistentErrors = hasPersistentErrors && !schemaMismatchError;
                  if (hasPersistentErrors) {
                    throw new RuntimeException(
                        String.format(
                            "Append to stream %s failed with Status Code %s. The stream may not exist.",
                            this.streamName, statusCode),
                        error);
                  }
                  try {
                    tryCreateTable.call();
                  } catch (Exception e) {
                    throw new RuntimeException(e);
                  }

                  int numRowsRetried = failedContext.protoRows.getSerializedRowsCount();
                  BigQuerySinkMetrics.appendRowsRowStatusCounter(
                          BigQuerySinkMetrics.RowStatus.RETRIED, errorCode, shortTableUrn)
                      .inc(numRowsRetried);

                  appendFailures.inc();
                  return RetryType.RETRY_ALL_OPERATIONS;
                },
                c -> {
                  if (runImmediately) {
                    this.inFlightBytes = Math.max(0L, this.inFlightBytes - c.payloadBytes);
                  }
                  int numRecordsAppended = c.protoRows.getSerializedRowsCount();
                  recordsAppended.inc(numRecordsAppended);
                  BigQuerySinkMetrics.appendRowsRowStatusCounter(
                          BigQuerySinkMetrics.RowStatus.SUCCESSFUL,
                          BigQuerySinkMetrics.OK,
                          shortTableUrn)
                      .inc(numRecordsAppended);

                  BigQuerySinkMetrics.reportSuccessfulRpcMetrics(
                      c, BigQuerySinkMetrics.RpcMethod.APPEND_ROWS, shortTableUrn);

                  DoFn.@Nullable OutputReceiver<TableRow> activeSuccessReceiver =
                      activeSuccessfulRowsReceiver != null
                          ? activeSuccessfulRowsReceiver
                          : successfulRowsReceiver;
                  if (activeSuccessReceiver != null) {
                    Descriptor descriptor = null;
                    try {
                      descriptor =
                          Preconditions.checkStateNotNull(appendClientInfo).getWrappedDescriptor();
                    } catch (DescriptorValidationException e) {
                      LOG.warn(
                          "Failure getting proto descriptor. Successful output will not be produced.",
                          e);
                    }
                    if (descriptor != null) {
                      for (int i = 0; i < c.protoRows.getSerializedRowsCount(); ++i) {
                        ByteString rowBytes = c.protoRows.getSerializedRowsList().get(i);
                        TableRow row;
                        try {
                          row =
                              Preconditions.checkStateNotNull(appendClientInfo)
                                  .toTableRow(rowBytes, successfulRowsPredicate);
                        } catch (Exception e) {
                          LOG.warn("Failure parsing TableRow", e);
                          continue;
                        }
                        org.joda.time.Instant timestamp = c.timestamps.get(i);
                        activeSuccessReceiver.outputWithTimestamp(row, timestamp);
                      }
                    }
                  }
                },
                r -> true,
                appendRowsContext);
        if (runImmediately) {
          retryManager.addAndRunOperation(op);
        } else {
          retryManager.addOperation(op);
        }
        maybeTickleCache();
        return rowsToProcess.getProtoRows().getSerializedRowsCount();
      }

      private AppendRowsPacket buildInserts(
          Iterable<StoragePayloadWithDeadline> payloads,
          DoFn.OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver) {
        Function<TimestampedValue<BigQueryStorageApiInsertError>, Boolean> failedRowsHandler =
            (autoUpdateSchemaStrictTimeout == null)
                ? tv -> {
                  rowsSentToFailedRowsCollection.inc();
                  BigQuerySinkMetrics.appendRowsRowStatusCounter(
                          BigQuerySinkMetrics.RowStatus.FAILED,
                          BigQuerySinkMetrics.SCHEMA_MISMATCHED,
                          shortTableUrn)
                      .inc(1);
                  failedRowsReceiver.outputWithTimestamp(tv.getValue(), tv.getTimestamp());
                  return true;
                }
                : tv -> false;

        PeekingIterator<StoragePayloadWithDeadline> peekingIterator =
            Iterators.peekingIterator(payloads.iterator());
        return AppendRowsPacket.fromStorageApiWritePayload(
            peekingIterator,
            Long.MAX_VALUE,
            schemaChangeDetectorHelper,
            GlobalWindow.INSTANCE.maxTimestamp(),
            getAppendClientInfo(true, null),
            failedRowsHandler);
      }

      String retrieveErrorDetails(Iterable<AppendRowsContext> failedContext) {
        return StreamSupport.stream(failedContext.spliterator(), false)
            .<@Nullable Throwable>map(AppendRowsContext::getError)
            .filter(Objects::nonNull)
            .map(
                thrw ->
                    Preconditions.checkStateNotNull(thrw).toString()
                        + "\n"
                        + Arrays.stream(Preconditions.checkStateNotNull(thrw).getStackTrace())
                            .map(StackTraceElement::toString)
                            .collect(Collectors.joining("\n")))
            .collect(Collectors.joining("\n"));
      }

      void postFlush() {
        // If we got a response indicating an updated schema, recreate the client.
        if (this.appendClientInfo != null
            && autoUpdateSchema
            && autoUpdateSchemaStrictTimeout == null) {
          @Nullable StreamAppendClient streamAppendClient =
              appendClientInfo.getStreamAppendClient();
          if (streamAppendClient != null) {
            Optional<TableSchema> updatedTableSchema =
                schemaChangeDetectorHelper.checkResponseForUpdatedSchema(
                    this.messageConverter.getTableSchema(), streamAppendClient);
            if (updatedTableSchema.isPresent()) {
              invalidateAppendClient(false);
              // TODO: This overwrites whatever is in the cache which can cause races between
              // threads.
              // A better approach would be to check the cache, and keep whichever schema is
              // "larger".
              appendClientInfo =
                  Preconditions.checkStateNotNull(
                      getAppendClientInfo(false, updatedTableSchema.get()));
            }
          }
        }
      }
    }

    private static final int MAX_IN_FLIGHT_FLUSHES = 8;
    private static final long MAX_IN_FLIGHT_BYTES = 16L * 1024L * 1024L;

    @Nullable Map<DestinationT, DestinationState> destinations = Maps.newHashMap();
    private transient @Nullable DestinationT lastDestination;
    private transient @Nullable DestinationState lastDestinationState;
    private transient DoFn.@Nullable OutputReceiver<BigQueryStorageApiInsertError>
        activeFailedRowsReceiver;
    private transient DoFn.@Nullable OutputReceiver<TableRow> activeSuccessfulRowsReceiver;
    final TwoLevelMessageConverterCache<DestinationT, ElementT> messageConverters;
    private transient @Nullable DatasetService maybeDatasetService;
    private transient @Nullable WriteStreamService maybeWriteStreamService;
    private int numPendingRecords = 0;
    private int numPendingRecordBytes = 0;
    private final int flushThresholdBytes;
    private final int flushThresholdCount;
    private final int maxRetries;
    final StorageApiDynamicDestinations<ElementT, DestinationT> dynamicDestinations;
    private final BigQueryServices bqServices;
    private final boolean useDefaultStream;
    private int streamAppendClientCount;
    private final @Nullable Map<String, String> bigLakeConfiguration;
    private final int initialMismatchRetryTimeMilliSec;

    WriteRecordsDoFnImpl(
        String operationName,
        StorageApiDynamicDestinations<ElementT, DestinationT> dynamicDestinations,
        BigQueryServices bqServices,
        boolean useDefaultStream,
        int flushThresholdBytes,
        int flushThresholdCount,
        int streamAppendClientCount,
        TupleTag<KV<String, String>> finalizeTag,
        TupleTag<BigQueryStorageApiInsertError> failedRowsTag,
        @Nullable TupleTag<TableRow> successfulRowsTag,
        Predicate<String> successfulRowsPredicate,
        boolean autoUpdateSchema,
        @Nullable Duration autoUpdateSchemaStrictTimeout,
        @Nullable TupleTag<KV<DestinationT, StoragePayloadWithDeadline>> mismatchedRowsTag,
        boolean ignoreUnknownValues,
        BigQueryIO.Write.CreateDisposition createDisposition,
        @Nullable String kmsKey,
        boolean usesCdc,
        AppendRowsRequest.MissingValueInterpretation defaultMissingValueInterpretation,
        int maxRetries,
        @Nullable Map<String, String> bigLakeConfiguration,
        int initialMismatchRetryTimeMilliSec) {
      this.messageConverters = new TwoLevelMessageConverterCache<>(operationName);
      this.dynamicDestinations = dynamicDestinations;
      this.bqServices = bqServices;
      this.useDefaultStream = useDefaultStream;
      this.flushThresholdBytes = flushThresholdBytes;
      this.flushThresholdCount = flushThresholdCount;
      this.streamAppendClientCount = streamAppendClientCount;
      this.finalizeTag = finalizeTag;
      this.failedRowsTag = failedRowsTag;
      this.successfulRowsTag = successfulRowsTag;
      this.successfulRowsPredicate = successfulRowsPredicate;
      this.autoUpdateSchema = autoUpdateSchema;
      this.autoUpdateSchemaStrictTimeout = autoUpdateSchemaStrictTimeout;
      this.mismatchedRowsTag = mismatchedRowsTag;
      this.ignoreUnknownValues = ignoreUnknownValues;
      this.createDisposition = createDisposition;
      this.kmsKey = kmsKey;
      this.usesCdc = usesCdc;
      this.defaultMissingValueInterpretation = defaultMissingValueInterpretation;
      this.maxRetries = maxRetries;
      this.bigLakeConfiguration = bigLakeConfiguration;
      this.initialMismatchRetryTimeMilliSec = initialMismatchRetryTimeMilliSec;
    }

    boolean shouldFlush(int recordBytes) {
      return numPendingRecords > flushThresholdCount
          || (((numPendingRecordBytes + recordBytes) > flushThresholdBytes)
              && numPendingRecords > 0);
    }

    private boolean canPipelineFlushes() {
      return !autoUpdateSchema && mismatchedRowsTag == null && successfulRowsTag == null;
    }

    Iterable<KV<DestinationT, StoragePayloadWithDeadline>> flushIfNecessary(
        DoFn.OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver,
        DoFn.@Nullable OutputReceiver<TableRow> successfulRowsReceiver,
        org.joda.time.@Nullable Instant startTimeForLocalRetry,
        int recordBytes)
        throws Exception {
      if (shouldFlush(recordBytes)) {
        forcedFlushes.inc();
        if (canPipelineFlushes()) {
          flushAsyncPipelined(failedRowsReceiver, successfulRowsReceiver, startTimeForLocalRetry);
          return Collections.emptyList();
        }
        // Fallback synchronous flush when autoUpdateSchema / mismatchedRowsTag is active.
        return flushAll(failedRowsReceiver, successfulRowsReceiver, startTimeForLocalRetry);
      }
      return Collections.emptyList();
    }

    private void flushAsyncPipelined(
        DoFn.OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver,
        DoFn.@Nullable OutputReceiver<TableRow> successfulRowsReceiver,
        org.joda.time.@Nullable Instant startTimeForLocalRetry)
        throws Exception {
      this.activeFailedRowsReceiver = failedRowsReceiver;
      this.activeSuccessfulRowsReceiver = successfulRowsReceiver;
      try {
        Map<DestinationT, DestinationState> destMap = Preconditions.checkStateNotNull(destinations);
        for (DestinationState destinationState : destMap.values()) {
          if (destinationState.pipelinedRetryManager != null) {
            destinationState.pipelinedRetryManager.drainCompleted();
          }
          if (!destinationState.pendingMessages.isEmpty()) {
            RetryManager<AppendRowsResponse, AppendRowsContext> rm =
                destinationState.getOrCreatePipelinedRetryManager();
            destinationState.flush(
                rm,
                startTimeForLocalRetry,
                failedRowsReceiver,
                successfulRowsReceiver,
                (d, m) -> {},
                true);
          }
        }
        numPendingRecords = 0;
        numPendingRecordBytes = 0;

        // Enforce bounded concurrency and memory across in-flight async AppendRows RPCs.
        while (true) {
          int totalOps = 0;
          long totalBytes = 0L;
          @Nullable DestinationState heaviest = null;
          int heaviestOps = 0;
          for (DestinationState ds : destMap.values()) {
            if (ds.pipelinedRetryManager != null) {
              int ops = ds.pipelinedRetryManager.getRemainingOperationCount();
              totalOps += ops;
              totalBytes += ds.inFlightBytes;
              if (ops > heaviestOps) {
                heaviestOps = ops;
                heaviest = ds;
              }
            }
          }
          if (heaviest == null
              || (totalOps < MAX_IN_FLIGHT_FLUSHES && totalBytes < MAX_IN_FLIGHT_BYTES)) {
            break;
          }
          Preconditions.checkStateNotNull(heaviest.pipelinedRetryManager).awaitHead();
        }
      } finally {
        this.activeFailedRowsReceiver = null;
        this.activeSuccessfulRowsReceiver = null;
      }
    }

    Iterable<KV<DestinationT, StoragePayloadWithDeadline>> flushAll(
        DoFn.OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver,
        DoFn.@Nullable OutputReceiver<TableRow> successfulRowsReceiver,
        org.joda.time.@Nullable Instant startTimeForLocalRetry)
        throws Exception {
      this.activeFailedRowsReceiver = failedRowsReceiver;
      this.activeSuccessfulRowsReceiver = successfulRowsReceiver;
      try {
        Map<DestinationT, DestinationState> destMap = Preconditions.checkStateNotNull(destinations);
        if (canPipelineFlushes()) {
          for (DestinationState destinationState : destMap.values()) {
            if (destinationState.pipelinedRetryManager != null) {
              destinationState.pipelinedRetryManager.drainCompleted();
            }
            if (!destinationState.pendingMessages.isEmpty()) {
              RetryManager<AppendRowsResponse, AppendRowsContext> rm =
                  destinationState.getOrCreatePipelinedRetryManager();
              destinationState.flush(
                  rm,
                  startTimeForLocalRetry,
                  failedRowsReceiver,
                  successfulRowsReceiver,
                  (d, m) -> {},
                  true);
            }
          }
          for (DestinationState destinationState : destMap.values()) {
            if (destinationState.pipelinedRetryManager != null) {
              destinationState.pipelinedRetryManager.await();
              destinationState.inFlightBytes = 0L;
            }
          }
          for (DestinationState destinationState : destMap.values()) {
            destinationState.postFlush();
          }
          numPendingRecords = 0;
          numPendingRecordBytes = 0;
          return Collections.emptyList();
        }

        List<KV<DestinationT, StoragePayloadWithDeadline>> mismatchedRows = Lists.newArrayList();
        List<RetryManager<AppendRowsResponse, AppendRowsContext>> retryManagers =
            Lists.newArrayListWithCapacity(destMap.size());
        long numRowsWritten = 0;
        for (DestinationState destinationState : destMap.values()) {
          RetryManager<AppendRowsResponse, AppendRowsContext> retryManager =
              new RetryManager<>(
                  Duration.standardSeconds(1),
                  Duration.standardSeconds(20),
                  maxRetries,
                  BigQuerySinkMetrics.throttledTimeCounter(
                      BigQuerySinkMetrics.RpcMethod.APPEND_ROWS));
          retryManagers.add(retryManager);
          numRowsWritten +=
              destinationState.flush(
                  retryManager,
                  startTimeForLocalRetry,
                  failedRowsReceiver,
                  successfulRowsReceiver,
                  (d, m) -> mismatchedRows.add(KV.of(d, m)));
          retryManager.run(false);
        }
        if (numRowsWritten > 0) {
          for (RetryManager<AppendRowsResponse, AppendRowsContext> retryManager : retryManagers) {
            retryManager.await();
          }
        }
        for (DestinationState destinationState : destMap.values()) {
          destinationState.postFlush();
        }
        numPendingRecords = 0;
        numPendingRecordBytes = 0;
        return mismatchedRows;
      } finally {
        this.activeFailedRowsReceiver = null;
        this.activeSuccessfulRowsReceiver = null;
      }
    }

    DatasetService getDatasetService(PipelineOptions pipelineOptions) {
      if (maybeDatasetService == null) {
        maybeDatasetService =
            bqServices.getDatasetService(pipelineOptions.as(BigQueryOptions.class));
      }
      return maybeDatasetService;
    }

    WriteStreamService getWriteStreamService(PipelineOptions pipelineOptions) {
      if (maybeWriteStreamService == null) {
        maybeWriteStreamService =
            bqServices.getWriteStreamService(pipelineOptions.as(BigQueryOptions.class));
      }
      return maybeWriteStreamService;
    }

    public void startBundle() throws IOException {
      destinations = Maps.newHashMap();
      lastDestination = null;
      lastDestinationState = null;
      numPendingRecords = 0;
      numPendingRecordBytes = 0;
    }

    DestinationState createDestinationState(
        PipelineOptions options,
        DestinationT destination,
        boolean useCdc,
        DatasetService datasetService,
        WriteStreamService writeStreamService,
        BigQueryOptions bigQueryOptions) {
      TableDestination tableDestination1 = dynamicDestinations.getTable(destination);
      checkArgument(
          tableDestination1 != null,
          "DynamicDestinations.getTable() may not return null, "
              + "but %s returned null for destination %s",
          dynamicDestinations,
          destination);
      @Nullable Coder<DestinationT> destinationCoder = dynamicDestinations.getDestinationCoder();
      // Eagerly resolve schema and table constraints while ProcessContext/OnTimerContext is active,
      // as dynamicDestinations may access side inputs which are not guaranteed to be available when
      // tryCreateTable is invoked during @FinishBundle.
      final com.google.api.services.bigquery.model.@Nullable TableSchema tableSchema =
          createDisposition == BigQueryIO.Write.CreateDisposition.CREATE_NEVER
              ? null
              : dynamicDestinations.getSchema(destination);
      final @Nullable TableConstraints tableConstraints =
          createDisposition == BigQueryIO.Write.CreateDisposition.CREATE_NEVER
              ? null
              : dynamicDestinations.getTableConstraints(destination);
      Callable<Boolean> tryCreateTable =
          () -> {
            CreateTableHelpers.possiblyCreateTable(
                options.as(BigQueryOptions.class),
                tableDestination1,
                () -> tableSchema,
                () -> tableConstraints,
                createDisposition,
                destinationCoder,
                kmsKey,
                bqServices,
                bigLakeConfiguration);
            return true;
          };

      MessageConverter<ElementT> messageConverter;
      try {
        messageConverter =
            messageConverters.get(
                destination, dynamicDestinations, options, datasetService, writeStreamService);
        Lineage.getSinks()
            .add(
                "bigquery",
                BigQueryHelpers.dataCatalogSegments(
                    tableDestination1.getTableReference(), bigQueryOptions));
        return new DestinationState(
            destination,
            tableDestination1,
            tableDestination1.getTableUrn(bigQueryOptions),
            tableDestination1.getShortTableUrn(),
            messageConverter,
            writeStreamService,
            useDefaultStream,
            streamAppendClientCount,
            bigQueryOptions.getUseStorageApiConnectionPool(),
            bigQueryOptions.getStorageWriteApiMaxRequestSize(),
            tryCreateTable,
            useCdc);
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }

    void writeFailedRows(
        DestinationT destination,
        Iterable<StoragePayloadWithDeadline> failedRows,
        String msg,
        String statusMetric,
        PipelineOptions pipelineOptions,
        org.joda.time.Instant defaultTs,
        DoFn.OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver)
        throws IOException {
      DatasetService initializedDatasetService = getDatasetService(pipelineOptions);
      WriteStreamService initializedWriteStreamService = getWriteStreamService(pipelineOptions);
      DestinationState state =
          Preconditions.checkStateNotNull(destinations)
              .computeIfAbsent(
                  destination,
                  d ->
                      createDestinationState(
                          pipelineOptions,
                          destination,
                          usesCdc,
                          initializedDatasetService,
                          initializedWriteStreamService,
                          pipelineOptions.as(BigQueryOptions.class)));
      state.writeFailedRows(failedRows, msg, statusMetric, defaultTs, failedRowsReceiver);
    }

    private String getDefaultStreamName(String tableUrn) {
      return BigQueryHelpers.stripPartitionDecorator(tableUrn) + "/streams/_default";
    }

    private String getDefaultStreamAppendClientCacheEntryKey(
        String tableUrn, int clientNumber, boolean includeCdcColumns) {
      String defaultStreamKey = getDefaultStreamName(tableUrn) + "-client" + clientNumber;
      // The storage write API doesn't currently allow both inserts and updates/deletes on the
      // same connection.
      // Once this limitation is removed, we can remove this.
      return includeCdcColumns ? defaultStreamKey + "-cdc" : defaultStreamKey;
    }

    void invalidateAllAppendClientsForTable(String tableUrn) {
      for (int i = 0; i < streamAppendClientCount; ++i) {
        String key = getDefaultStreamAppendClientCacheEntryKey(tableUrn, i, usesCdc);
        APPEND_CLIENTS.invalidate(key);
      }
    }

    Iterable<KV<DestinationT, StoragePayloadWithDeadline>> processElement(
        PipelineOptions pipelineOptions,
        KV<DestinationT, StoragePayloadWithDeadline> element,
        org.joda.time.@Nullable Instant startTimeForLocalRetry,
        DoFn.MultiOutputReceiver o)
        throws Exception {
      DestinationT key = element.getKey();
      DestinationState state = lastDestinationState;
      DestinationT cachedDest = lastDestination;
      if (state == null || cachedDest == null || !(cachedDest == key || cachedDest.equals(key))) {
        DatasetService initializedDatasetService = getDatasetService(pipelineOptions);
        WriteStreamService initializedWriteStreamService = getWriteStreamService(pipelineOptions);
        state =
            Preconditions.checkStateNotNull(destinations)
                .computeIfAbsent(
                    key,
                    destination ->
                        createDestinationState(
                            pipelineOptions,
                            destination,
                            usesCdc,
                            initializedDatasetService,
                            initializedWriteStreamService,
                            pipelineOptions.as(BigQueryOptions.class)));
        lastDestination = key;
        lastDestinationState = state;
      }

      int recordBytes = element.getValue().getStoragePayload().getPayload().length;
      Iterable<KV<DestinationT, StoragePayloadWithDeadline>> mismatchedRows;
      if (shouldFlush(recordBytes)) {
        DoFn.OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver =
            o.get(failedRowsTag);
        DoFn.@Nullable OutputReceiver<TableRow> successfulRowsReceiver =
            (successfulRowsTag != null) ? o.get(successfulRowsTag) : null;
        mismatchedRows =
            flushIfNecessary(
                failedRowsReceiver, successfulRowsReceiver, startTimeForLocalRetry, recordBytes);
      } else {
        mismatchedRows = Collections.emptyList();
      }
      state.addMessage(element.getValue());
      ++numPendingRecords;
      numPendingRecordBytes += recordBytes;

      return mismatchedRows;
    }

    public Iterable<KV<DestinationT, StoragePayloadWithDeadline>> finishBundle(
        DoFn.OutputReceiver<BigQueryStorageApiInsertError> failedRowsReceiver,
        DoFn.@Nullable OutputReceiver<TableRow> successfulRowsReceiver,
        DoFn.OutputReceiver<KV<String, String>> finalizeOutputReceiver,
        org.joda.time.@Nullable Instant startTimeForLocalRetry)
        throws Exception {

      Iterable<KV<DestinationT, StoragePayloadWithDeadline>> mismatchedRows;
      try {
        mismatchedRows =
            flushAll(failedRowsReceiver, successfulRowsReceiver, startTimeForLocalRetry);

        final Map<DestinationT, DestinationState> destinations =
            Preconditions.checkStateNotNull(this.destinations);
        for (DestinationState state : destinations.values()) {
          if (!useDefaultStream && !Strings.isNullOrEmpty(state.streamName)) {
            finalizeOutputReceiver.output(KV.of(state.tableUrn, state.streamName));
          }
        }
      } finally {
        final Map<DestinationT, DestinationState> destinations =
            Preconditions.checkStateNotNull(this.destinations);
        destinations.values().forEach(DestinationState::teardown);
        destinations.clear();
        this.destinations = null;
        this.lastDestination = null;
        this.lastDestinationState = null;
      }
      return mismatchedRows;
    }

    public void teardown() {
      destinations = null;
      lastDestination = null;
      lastDestinationState = null;
      try {
        if (maybeWriteStreamService != null) {
          maybeWriteStreamService.close();
          maybeWriteStreamService = null;
        }
        if (maybeDatasetService != null) {
          maybeDatasetService.close();
          maybeDatasetService = null;
        }
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
  }
}
