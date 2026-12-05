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
package org.apache.beam.sdk.io.gcp.spanner;

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import com.google.auto.service.AutoService;
import com.google.auto.value.AutoValue;
import com.google.cloud.ServiceFactory;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Options.RpcPriority;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import java.io.Serializable;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.gcp.spanner.SpannerIO.FailureMode;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldDescription;
import org.apache.beam.sdk.schemas.logicaltypes.MicrosInstant;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.schemas.transforms.TypedSchemaTransformProvider;
import org.apache.beam.sdk.schemas.transforms.providers.ErrorHandling;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.FlatMapElements;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.annotations.VisibleForTesting;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Strings;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableSet;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.joda.time.Duration;

@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
/**
 * A provider for writing to Cloud Spanner using the Schema Transform Provider.
 *
 * <p>This provider enables writing to Cloud Spanner with support for error handling during the
 * write process. Configuration is managed through the {@link
 * SpannerWriteSchemaTransformConfiguration} class, allowing users to specify project, instance,
 * database, table, and error handling strategies.
 *
 * <p>The transformation uses the {@link SpannerIO} to perform the write operation and provides
 * options to handle failed mutations, either by throwing an error, or passing the failed mutation
 * further in the pipeline for dealing with accordingly.
 *
 * <p>When {@link SpannerWriteSchemaTransformConfiguration#getEmitWriteResults()} is set, the
 * transform also emits one row per batch committed to Cloud Spanner on the {@code write_results}
 * output. Each row has the fields {@code mutation_count} ({@code INT64}), {@code commit_timestamp}
 * and {@code snapshot_timestamp} (nullable {@link MicrosInstant}), taken from the {@link
 * WriteResults} of the commit (see {@link SpannerIO.Write#withWriteResults()}).
 */
@AutoService(SchemaTransformProvider.class)
public class SpannerWriteSchemaTransformProvider
    extends TypedSchemaTransformProvider<
        SpannerWriteSchemaTransformProvider.SpannerWriteSchemaTransformConfiguration> {

  /** The output that holds the {@link WriteResults} rows, if they're enabled. */
  static final String WRITE_RESULTS_OUTPUT = "write_results";

  /**
   * The schema of the rows on the {@code write_results} output. Each row describes one batch of
   * mutations committed to Cloud Spanner. Spanner commit timestamps have microsecond granularity,
   * so {@link MicrosInstant} holds them without loss. Snapshot timestamps can carry nanoseconds,
   * which are truncated to microseconds.
   */
  static final Schema WRITE_RESULTS_SCHEMA =
      Schema.builder()
          .addInt64Field("mutation_count")
          .addNullableField("commit_timestamp", Schema.FieldType.logicalType(new MicrosInstant()))
          .addNullableField("snapshot_timestamp", Schema.FieldType.logicalType(new MicrosInstant()))
          .build();

  private static final ImmutableSet<String> VALID_PRIORITIES =
      ImmutableSet.of(RpcPriority.LOW.name(), RpcPriority.MEDIUM.name(), RpcPriority.HIGH.name());

  @Override
  public String identifier() {
    return "beam:schematransform:org.apache.beam:spanner_write:v1";
  }

  @Override
  public String description() {
    return "Performs a bulk write to a Google Cloud Spanner table.\n"
        + "\n"
        + "Example configuration for performing a write to a single table: ::\n"
        + "\n"
        + "    - type: WriteToSpanner\n"
        + "      config:\n"
        + "        project: 'my-project-id'\n"
        + "        instance: 'my-instance-id'\n"
        + "        database: 'my-database'\n"
        + "        table: 'my-table'\n"
        + "\n"
        + "Set emit_write_results to true to also get a write_results output, with one row per "
        + "batch committed to Spanner. Each row holds the number of mutations applied "
        + "(mutation_count) and the commit and snapshot timestamps of the transaction.\n"
        + "\n"
        + "Note: See <a href=\""
        + "https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/io/gcp/spanner/SpannerIO.html\">"
        + "SpannerIO</a> for more advanced information.";
  }

  @Override
  protected Class<SpannerWriteSchemaTransformConfiguration> configurationClass() {
    return SpannerWriteSchemaTransformConfiguration.class;
  }

  @Override
  protected SchemaTransform from(SpannerWriteSchemaTransformConfiguration configuration) {
    return new SpannerSchemaTransformWrite(configuration);
  }

  static class SpannerSchemaTransformWrite extends SchemaTransform implements Serializable {
    private final SpannerWriteSchemaTransformConfiguration configuration;
    private @Nullable ServiceFactory<Spanner, SpannerOptions> serviceFactory = null;

    SpannerSchemaTransformWrite(SpannerWriteSchemaTransformConfiguration configuration) {
      configuration.validate();
      this.configuration = configuration;
    }

    @VisibleForTesting
    void setServiceFactory(ServiceFactory<Spanner, SpannerOptions> serviceFactory) {
      this.serviceFactory = serviceFactory;
    }

    // A generic counter for PCollection of Row. Will be initialized with the given
    // name argument. Performs element-wise counter of the input PCollection.
    private static class ElementCounterFn extends DoFn<Row, Row> {

      private Counter spannerGenericElementCounter;
      private Long elementsInBundle = 0L;

      ElementCounterFn(String name) {
        this.spannerGenericElementCounter =
            Metrics.counter(SpannerSchemaTransformWrite.class, name);
      }

      @ProcessElement
      public void process(ProcessContext c) {
        this.elementsInBundle += 1;
        c.output(c.element());
      }

      @FinishBundle
      public void finish(@SuppressWarnings("unused") FinishBundleContext c) {
        this.spannerGenericElementCounter.inc(this.elementsInBundle);
        this.elementsInBundle = 0L;
      }
    }

    private static class NoOutputDoFn<T> extends DoFn<T, Row> {
      @ProcessElement
      public void process(@SuppressWarnings("unused") ProcessContext c) {}
    }

    /** Builds the {@link SpannerIO.Write} that this transform applies, from its configuration. */
    @VisibleForTesting
    SpannerIO.Write buildWrite() {
      boolean handleErrors = ErrorHandling.hasOutput(configuration.getErrorHandling());
      SpannerIO.Write write =
          SpannerIO.write()
              .withProjectId(configuration.getProjectId())
              .withDatabaseId(configuration.getDatabaseId())
              .withInstanceId(configuration.getInstanceId())
              .withFailureMode(handleErrors ? FailureMode.REPORT_FAILURES : FailureMode.FAIL_FAST);

      String priority = configuration.getPriority();
      if (priority != null) {
        write =
            write.withSpannerConfig(
                write
                    .getSpannerConfig()
                    .withRpcPriority(RpcPriority.valueOf(priority.toUpperCase(Locale.ROOT))));
      }
      Long maxCommitDelayMillis = configuration.getMaxCommitDelayMillis();
      if (maxCommitDelayMillis != null) {
        write = write.withMaxCommitDelay(maxCommitDelayMillis);
      }
      String transactionTag = configuration.getTransactionTag();
      if (!Strings.isNullOrEmpty(transactionTag)) {
        write = write.withTransactionTag(transactionTag);
      }
      Boolean excludeTxnFromChangeStreams = configuration.getExcludeTxnFromChangeStreams();
      if (excludeTxnFromChangeStreams != null) {
        write = write.withExcludeTxnFromChangeStreams(excludeTxnFromChangeStreams);
      }
      Long maxBatchSizeBytes = configuration.getMaxBatchSizeBytes();
      if (maxBatchSizeBytes != null) {
        write = write.withBatchSizeBytes(maxBatchSizeBytes);
      }
      Long maxNumberMutations = configuration.getMaxNumberMutations();
      if (maxNumberMutations != null) {
        write = write.withMaxNumMutations(maxNumberMutations);
      }
      Long maxNumberRows = configuration.getMaxNumberRows();
      if (maxNumberRows != null) {
        write = write.withMaxNumRows(maxNumberRows);
      }
      Long groupingFactor = configuration.getGroupingFactor();
      if (groupingFactor != null) {
        write = write.withGroupingFactor(Math.toIntExact(groupingFactor));
      }
      Long commitDeadlineSeconds = configuration.getCommitDeadlineSeconds();
      if (commitDeadlineSeconds != null) {
        write = write.withCommitDeadline(Duration.standardSeconds(commitDeadlineSeconds));
      }
      Long maxCumulativeBackoffSeconds = configuration.getMaxCumulativeBackoffSeconds();
      if (maxCumulativeBackoffSeconds != null) {
        write =
            write.withMaxCumulativeBackoff(Duration.standardSeconds(maxCumulativeBackoffSeconds));
      }
      String host = configuration.getHost();
      if (!Strings.isNullOrEmpty(host)) {
        write = write.withHost(host);
      }
      String emulatorHost = configuration.getEmulatorHost();
      if (!Strings.isNullOrEmpty(emulatorHost)) {
        write = write.withEmulatorHost(emulatorHost);
      }
      if (serviceFactory != null) {
        write = write.withServiceFactory(serviceFactory);
      }
      if (Boolean.TRUE.equals(configuration.getEmitWriteResults())) {
        // Turn on commit stats on the Write itself instead of using withWriteResults(), which
        // returns only the WriteResults. This way the same SpannerWriteResult also keeps the
        // failed mutations, so the write results and error_handling can be used together.
        write = write.toBuilder().setCommitStats(true).build();
      }
      return write;
    }

    static Row writeResultsToRow(WriteResults writeResults) {
      return Row.withSchema(WRITE_RESULTS_SCHEMA)
          .withFieldValue("mutation_count", writeResults.getMutationCount())
          .withFieldValue("commit_timestamp", toInstant(writeResults.getCommitTimestamp()))
          .withFieldValue("snapshot_timestamp", toInstant(writeResults.getSnapshotTimestamp()))
          .build();
    }

    /**
     * Converts a Spanner {@link Timestamp} to an {@link Instant} for a {@link MicrosInstant} field.
     * Commit timestamps have microsecond granularity, but snapshot timestamps can carry
     * nanoseconds, and {@link MicrosInstant} rejects sub-microsecond values, so this truncates to
     * microseconds.
     */
    private static @Nullable Instant toInstant(@Nullable Timestamp timestamp) {
      return timestamp == null
          ? null
          : Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos())
              .truncatedTo(ChronoUnit.MICROS);
    }

    @Override
    public PCollectionRowTuple expand(@NonNull PCollectionRowTuple input) {
      boolean handleErrors = ErrorHandling.hasOutput(configuration.getErrorHandling());
      SpannerWriteResult result =
          input
              .get("input")
              .apply(
                  MapElements.into(TypeDescriptor.of(Mutation.class))
                      .via(
                          (Row row) ->
                              MutationUtils.createMutationFromBeamRows(
                                  Mutation.newInsertOrUpdateBuilder(configuration.getTableId()),
                                  Objects.requireNonNull(row))))
              .apply(buildWrite());

      PCollection<Row> postWrite =
          result
              .getFailedMutations()
              .apply("post-write", ParDo.of(new NoOutputDoFn<MutationGroup>()))
              .setRowSchema(Schema.of());
      PCollectionRowTuple output = PCollectionRowTuple.of("post-write", postWrite);

      if (Boolean.TRUE.equals(configuration.getEmitWriteResults())) {
        PCollection<WriteResults> writeResults =
            Objects.requireNonNull(
                result.getWriteResults(),
                "Write results are missing although commit stats are on.");
        output =
            output.and(
                WRITE_RESULTS_OUTPUT,
                writeResults
                    .apply(
                        "write-results-to-rows",
                        MapElements.into(TypeDescriptors.rows())
                            .via(SpannerSchemaTransformWrite::writeResultsToRow))
                    .setRowSchema(WRITE_RESULTS_SCHEMA));
      }

      if (!handleErrors) {
        return output;
      }

      Schema inputSchema = input.get("input").getSchema();
      Schema failureSchema = ErrorHandling.errorSchema(inputSchema);

      PCollection<Row> failures =
          result
              .getFailedMutations()
              .apply(
                  FlatMapElements.into(TypeDescriptors.rows())
                      .via(
                          mtg ->
                              StreamSupport.stream(Objects.requireNonNull(mtg).spliterator(), false)
                                  .map(
                                      mutation ->
                                          Row.withSchema(failureSchema)
                                              .withFieldValue(
                                                  "error_message",
                                                  String.format(
                                                      "%s operation failed at instance: %s, database: %s, table: %s",
                                                      mutation.getOperation(),
                                                      configuration.getInstanceId(),
                                                      configuration.getDatabaseId(),
                                                      mutation.getTable()))
                                              .withFieldValue(
                                                  "failed_row",
                                                  MutationUtils.createRowFromMutation(
                                                      inputSchema, mutation))
                                              .build())
                                  .collect(Collectors.toList())))
              .setRowSchema(failureSchema)
              .apply("error-count", ParDo.of(new ElementCounterFn("Spanner-write-error-counter")))
              .setRowSchema(failureSchema);

      return output.and(configuration.getErrorHandling().getOutput(), failures);
    }
  }

  @Override
  public List<String> inputCollectionNames() {
    return Collections.singletonList("input");
  }

  @Override
  public List<String> outputCollectionNames() {
    return Arrays.asList("post-write", "errors", WRITE_RESULTS_OUTPUT);
  }

  @AutoValue
  @DefaultSchema(AutoValueSchema.class)
  public abstract static class SpannerWriteSchemaTransformConfiguration implements Serializable {

    @SchemaFieldDescription("Specifies the Cloud Spanner instance.")
    public abstract String getInstanceId();

    @SchemaFieldDescription("Specifies the Cloud Spanner database.")
    public abstract String getDatabaseId();

    @SchemaFieldDescription("Specifies the Cloud Spanner table.")
    public abstract String getTableId();

    @SchemaFieldDescription("Specifies the GCP project.")
    @Nullable
    public abstract String getProjectId();

    @SchemaFieldDescription("Whether and how to handle write errors.")
    @Nullable
    public abstract ErrorHandling getErrorHandling();

    @SchemaFieldDescription(
        "If true, emits one row per batch committed to Cloud Spanner on the 'write_results' "
            + "output, with the number of mutations applied (mutation_count) and the commit and "
            + "snapshot timestamps of the transaction, at microsecond precision (a snapshot "
            + "timestamp's nanoseconds are truncated). This requests commit statistics from "
            + "Spanner. Defaults to false.")
    @Nullable
    public abstract Boolean getEmitWriteResults();

    @SchemaFieldDescription(
        "The RPC priority of the write requests: LOW, MEDIUM or HIGH. Defaults to MEDIUM.")
    @Nullable
    public abstract String getPriority();

    @SchemaFieldDescription(
        "The maximum time, in milliseconds, that Cloud Spanner may delay a commit to batch it with "
            + "other writes, trading some latency for throughput. If unset, Spanner chooses the "
            + "delay. See https://cloud.google.com/spanner/docs/throughput-optimized-writes.")
    @Nullable
    public abstract Long getMaxCommitDelayMillis();

    @SchemaFieldDescription("The transaction tag to set on the write transactions.")
    @Nullable
    public abstract String getTransactionTag();

    @SchemaFieldDescription(
        "If true, the write transactions are excluded from change streams that were created with "
            + "the DDL option allow_txn_exclusion=true. Defaults to false.")
    @Nullable
    public abstract Boolean getExcludeTxnFromChangeStreams();

    @SchemaFieldDescription(
        "The maximum size, in bytes, of the mutations in one batch committed to Cloud Spanner. "
            + "Defaults to 1048576 (1 MiB). A value of 0 or 1 disables batching, so each row is "
            + "written in its own transaction.")
    @Nullable
    public abstract Long getMaxBatchSizeBytes();

    @SchemaFieldDescription(
        "The maximum number of mutated cells in one batch committed to Cloud Spanner. Defaults "
            + "to 5000. A value of 0 or 1 disables batching.")
    @Nullable
    public abstract Long getMaxNumberMutations();

    @SchemaFieldDescription(
        "The maximum number of mutated rows in one batch committed to Cloud Spanner. Defaults to "
            + "500. A value of 0 or 1 disables batching.")
    @Nullable
    public abstract Long getMaxNumberRows();

    @SchemaFieldDescription(
        "How many batches' worth of mutations are gathered and sorted by key before they are "
            + "split into batches, so that each batch touches few splits. The gathered mutations "
            + "are held in worker memory. 1 turns off the sorting. Defaults to 1000 for bounded "
            + "input and 1 for unbounded input.")
    @Nullable
    public abstract Long getGroupingFactor();

    @SchemaFieldDescription(
        "The deadline, in seconds, for each commit call to Cloud Spanner. Commits that fail with "
            + "DEADLINE_EXCEEDED are retried with backoff, up to max_cumulative_backoff_seconds. "
            + "Defaults to 15.")
    @Nullable
    public abstract Long getCommitDeadlineSeconds();

    @SchemaFieldDescription(
        "The maximum total time, in seconds, spent backing off and retrying a batch after "
            + "DEADLINE_EXCEEDED errors. After that, the batch fails and is handled according to "
            + "error_handling. Defaults to 900 (15 minutes).")
    @Nullable
    public abstract Long getMaxCumulativeBackoffSeconds();

    @SchemaFieldDescription(
        "The Cloud Spanner host to connect to. Defaults to https://batch-spanner.googleapis.com/.")
    @Nullable
    public abstract String getHost();

    @SchemaFieldDescription(
        "The host and port of a Cloud Spanner emulator to write to instead of Cloud Spanner, for "
            + "example localhost:9010.")
    @Nullable
    public abstract String getEmulatorHost();

    public static Builder builder() {
      return new AutoValue_SpannerWriteSchemaTransformProvider_SpannerWriteSchemaTransformConfiguration
          .Builder();
    }

    @AutoValue.Builder
    public abstract static class Builder {
      public abstract Builder setProjectId(String projectId);

      public abstract Builder setInstanceId(String instanceId);

      public abstract Builder setDatabaseId(String databaseId);

      public abstract Builder setTableId(String tableId);

      public abstract Builder setErrorHandling(ErrorHandling errorHandling);

      public abstract Builder setEmitWriteResults(Boolean emitWriteResults);

      public abstract Builder setPriority(String priority);

      public abstract Builder setMaxCommitDelayMillis(Long maxCommitDelayMillis);

      public abstract Builder setTransactionTag(String transactionTag);

      public abstract Builder setExcludeTxnFromChangeStreams(Boolean excludeTxnFromChangeStreams);

      public abstract Builder setMaxBatchSizeBytes(Long maxBatchSizeBytes);

      public abstract Builder setMaxNumberMutations(Long maxNumberMutations);

      public abstract Builder setMaxNumberRows(Long maxNumberRows);

      public abstract Builder setGroupingFactor(Long groupingFactor);

      public abstract Builder setCommitDeadlineSeconds(Long commitDeadlineSeconds);

      public abstract Builder setMaxCumulativeBackoffSeconds(Long maxCumulativeBackoffSeconds);

      public abstract Builder setHost(String host);

      public abstract Builder setEmulatorHost(String emulatorHost);

      public abstract SpannerWriteSchemaTransformConfiguration build();
    }

    public void validate() {
      String invalidConfigMessage = "Invalid Spanner Write configuration: ";

      checkArgument(
          !Strings.isNullOrEmpty(this.getInstanceId()),
          invalidConfigMessage + "Instance ID for a Spanner Write must be specified.");

      checkArgument(
          !Strings.isNullOrEmpty(this.getDatabaseId()),
          invalidConfigMessage + "Database ID for a Spanner Write must be specified.");

      checkArgument(
          !Strings.isNullOrEmpty(this.getTableId()),
          invalidConfigMessage + "Table ID for a Spanner Write must be specified.");

      String priority = this.getPriority();
      checkArgument(
          priority == null || VALID_PRIORITIES.contains(priority.toUpperCase(Locale.ROOT)),
          invalidConfigMessage + "priority must be one of LOW, MEDIUM or HIGH, but was '%s'.",
          priority);

      Long maxCommitDelayMillis = this.getMaxCommitDelayMillis();
      checkArgument(
          maxCommitDelayMillis == null || maxCommitDelayMillis >= 0,
          invalidConfigMessage + "max_commit_delay_millis must not be negative, but was %s.",
          maxCommitDelayMillis);

      checkNotNegative(invalidConfigMessage, "max_batch_size_bytes", this.getMaxBatchSizeBytes());
      checkNotNegative(invalidConfigMessage, "max_number_mutations", this.getMaxNumberMutations());
      checkNotNegative(invalidConfigMessage, "max_number_rows", this.getMaxNumberRows());

      Long groupingFactor = this.getGroupingFactor();
      checkArgument(
          groupingFactor == null || (groupingFactor >= 1 && groupingFactor <= Integer.MAX_VALUE),
          invalidConfigMessage + "grouping_factor must be between 1 and %s, but was %s.",
          Integer.MAX_VALUE,
          groupingFactor);

      checkPositive(
          invalidConfigMessage, "commit_deadline_seconds", this.getCommitDeadlineSeconds());
      checkPositive(
          invalidConfigMessage,
          "max_cumulative_backoff_seconds",
          this.getMaxCumulativeBackoffSeconds());
    }

    private static void checkNotNegative(
        String invalidConfigMessage, String field, @Nullable Long value) {
      checkArgument(
          value == null || value >= 0,
          invalidConfigMessage + "%s must not be negative, but was %s.",
          field,
          value);
    }

    private static void checkPositive(
        String invalidConfigMessage, String field, @Nullable Long value) {
      checkArgument(
          value == null || value > 0,
          invalidConfigMessage + "%s must be positive, but was %s.",
          field,
          value);
    }
  }
}
