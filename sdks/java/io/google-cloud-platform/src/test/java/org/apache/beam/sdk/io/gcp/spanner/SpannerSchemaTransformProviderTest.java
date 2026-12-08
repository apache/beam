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

import static org.apache.beam.sdk.io.gcp.spanner.SpannerReadSchemaTransformProvider.SpannerReadSchemaTransformConfiguration;
import static org.apache.beam.sdk.io.gcp.spanner.SpannerWriteSchemaTransformProvider.SpannerWriteSchemaTransformConfiguration;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.CommitResponse;
import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.InstanceConfigId;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.Options.ReadQueryUpdateTransactionOption;
import com.google.cloud.spanner.Options.RpcPriority;
import com.google.cloud.spanner.OptionsImposter;
import com.google.cloud.spanner.ReadOnlyTransaction;
import com.google.cloud.spanner.SpannerExceptionFactory;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Value;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.ServiceLoader;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.StreamSupport;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.io.gcp.spanner.SpannerIO.FailureMode;
import org.apache.beam.sdk.io.gcp.spanner.SpannerWriteSchemaTransformProvider.SpannerSchemaTransformWrite;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.schemas.transforms.providers.ErrorHandling;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.FlatMapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableSet;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Lists;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.Sets;
import org.joda.time.Duration;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;

/**
 * Tests for {@link org.apache.beam.sdk.io.gcp.spanner.SpannerReadSchemaTransformProvider} and
 * {@link org.apache.beam.sdk.io.gcp.spanner.SpannerWriteSchemaTransformProvider}.
 */
@RunWith(JUnit4.class)
public class SpannerSchemaTransformProviderTest {

  @Rule
  public final transient TestPipeline pipeline =
      TestPipeline.create().enableAbandonedNodeEnforcement(false);

  @Test
  public void testSpannerWriteValidations() {

    // Missing instanceId should throw IllegalArgumentException
    assertThrows(
        IllegalStateException.class,
        () -> {
          SpannerWriteSchemaTransformConfiguration.builder()
              .setDatabaseId("validDatabase")
              .setTableId("validTable")
              .build()
              .validate();
        });

    // Missing databaseId should throw IllegalArgumentException
    assertThrows(
        IllegalStateException.class,
        () -> {
          SpannerWriteSchemaTransformConfiguration.builder()
              .setInstanceId("validInstance")
              .setTableId("validTable")
              .build()
              .validate();
        });

    // Missing tableId should throw IllegalArgumentException
    assertThrows(
        IllegalStateException.class,
        () -> {
          SpannerWriteSchemaTransformConfiguration.builder()
              .setInstanceId("validInstance")
              .setDatabaseId("validDatabase")
              .build()
              .validate();
        });

    // Valid config should NOT throw any exceptions
    SpannerWriteSchemaTransformConfiguration.builder()
        .setInstanceId("validInstance")
        .setDatabaseId("validDatabase")
        .setTableId("validTable")
        .build()
        .validate();

    // Unknown priority should throw IllegalArgumentException
    IllegalArgumentException badPriority =
        assertThrows(
            IllegalArgumentException.class,
            () -> writeConfig().setPriority("URGENT").build().validate());
    assertTrue(badPriority.getMessage().contains("'URGENT'"));

    // Negative max commit delay should throw IllegalArgumentException
    assertThrows(
        IllegalArgumentException.class,
        () -> writeConfig().setMaxCommitDelayMillis(-1L).build().validate());

    // The transform validates its configuration when it's built
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new SpannerWriteSchemaTransformProvider().from(writeConfig().setPriority("").build()));

    // Valid write options, with the priority in any case
    writeConfig()
        .setEmitWriteResults(true)
        .setPriority("low")
        .setMaxCommitDelayMillis(0L)
        .setTransactionTag("tag")
        .setExcludeTxnFromChangeStreams(true)
        .build()
        .validate();
  }

  @Test
  public void testSpannerReadValidations() {

    // Missing instanceId should throw
    assertThrows(
        IllegalStateException.class,
        () -> {
          SpannerReadSchemaTransformConfiguration.builder()
              .setDatabaseId("db")
              .setTableId("table")
              .build()
              .validate();
        });

    // Missing databaseId should throw
    assertThrows(
        IllegalStateException.class,
        () -> {
          SpannerReadSchemaTransformConfiguration.builder()
              .setInstanceId("instance")
              .setTableId("table")
              .build()
              .validate();
        });

    // Missing both tableId and query should throw
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          SpannerReadSchemaTransformConfiguration.builder()
              .setInstanceId("instance")
              .setDatabaseId("db")
              .build()
              .validate();
        });

    // TableId without columns should throw
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          SpannerReadSchemaTransformConfiguration.builder()
              .setInstanceId("instance")
              .setDatabaseId("db")
              .setTableId("table")
              .build()
              .validate();
        });

    // Valid table-based read config
    SpannerReadSchemaTransformConfiguration.builder()
        .setInstanceId("instance")
        .setDatabaseId("db")
        .setTableId("table")
        .setColumns(Arrays.asList("col1"))
        .build()
        .validate();

    // Valid query-based config
    SpannerReadSchemaTransformConfiguration.builder()
        .setInstanceId("instance")
        .setDatabaseId("db")
        .setQuery("SELECT * FROM table")
        .build()
        .validate();

    // Both query and tableId provided – should throw if mutually exclusive
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          SpannerReadSchemaTransformConfiguration.builder()
              .setInstanceId("instance")
              .setDatabaseId("db")
              .setQuery("SELECT * FROM table")
              .setTableId("table")
              .build()
              .validate();
        });
  }

  @Test
  public void testReadBuildTransform() {
    SpannerReadSchemaTransformProvider provider = new SpannerReadSchemaTransformProvider();
    provider.from(
        SpannerReadSchemaTransformConfiguration.builder()
            .setProjectId("test-project")
            .setInstanceId("test-instance")
            .setDatabaseId("test-database")
            .setQuery("SELECT * FROM users")
            .build());
  }

  @Test
  public void testWriteBuildTransform() {
    SpannerWriteSchemaTransformProvider provider = new SpannerWriteSchemaTransformProvider();
    provider.from(
        SpannerWriteSchemaTransformConfiguration.builder()
            .setProjectId("test-project")
            .setInstanceId("test-instance")
            .setDatabaseId("test-database")
            .setTableId("test-table")
            .build());
  }

  @Test
  public void testReadFindTransformAndMakeItWork() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);
    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == SpannerReadSchemaTransformProvider.class)
            .collect(Collectors.toList());

    assertFalse("SpannerReadSchemaTransformProvider not found", providers.isEmpty());

    SchemaTransformProvider spannerProvider = providers.get(0);

    // Check expected output and input collection names (adjust if different)
    assertEquals(Lists.newArrayList("output", "errors"), spannerProvider.outputCollectionNames());
    assertEquals(Lists.newArrayList(), spannerProvider.inputCollectionNames());

    assertEquals(
        Sets.newHashSet(
            "project_id",
            "instance_id",
            "database_id",
            "table_id",
            "query",
            "columns",
            "index",
            "batching",
            "error_handling"),
        spannerProvider.configurationSchema().getFields().stream()
            .map(field -> field.getName())
            .collect(Collectors.toSet()));
  }

  @Test
  public void testWriteFindTransformAndMakeItWork() {
    ServiceLoader<SchemaTransformProvider> serviceLoader =
        ServiceLoader.load(SchemaTransformProvider.class);

    List<SchemaTransformProvider> providers =
        StreamSupport.stream(serviceLoader.spliterator(), false)
            .filter(provider -> provider.getClass() == SpannerWriteSchemaTransformProvider.class)
            .collect(Collectors.toList());

    assertFalse("SpannerWriteSchemaTransformProvider not found", providers.isEmpty());

    SchemaTransformProvider spannerWriteProvider = providers.get(0);

    // Typically write transforms output to 'output' and 'errors' collections (adjust if needed)
    assertEquals(
        Lists.newArrayList("post-write", "errors", "write_results"),
        spannerWriteProvider.outputCollectionNames());

    assertEquals(
        Sets.newHashSet(
            "instance_id",
            "database_id",
            "table_id",
            "project_id",
            "error_handling",
            "emit_write_results",
            "priority",
            "max_commit_delay_millis",
            "transaction_tag",
            "exclude_txn_from_change_streams",
            "max_batch_size_bytes",
            "max_number_mutations",
            "max_number_rows",
            "grouping_factor",
            "commit_deadline_seconds",
            "max_cumulative_backoff_seconds",
            "host",
            "emulator_host"),
        spannerWriteProvider.configurationSchema().getFields().stream()
            .map(field -> field.getName())
            .collect(Collectors.toSet()));
  }

  @Test
  public void testErrorFnCapturesStructFailureAsRow() {

    Struct badStruct =
        Struct.newBuilder().set("non_existing_field").to(Value.string("bad_value")).build();

    // Define a mismatched schema (does not match the struct)
    Schema expectedSchema = Schema.builder().addStringField("id").build(); // "id" not in struct

    TupleTag<Row> outputTag = SpannerReadSchemaTransformProvider.OUTPUT_TAG;
    TupleTag<Row> errorTag = SpannerReadSchemaTransformProvider.ERROR_TAG;

    PCollection<Struct> spannerRows = pipeline.apply("CreateBadStruct", Create.of(badStruct));

    PCollectionTuple result =
        spannerRows.apply(
            ParDo.of(
                    new SpannerReadSchemaTransformProvider.ErrorFn(
                        "test-counter",
                        SpannerReadSchemaTransformProvider.ERROR_SCHEMA,
                        expectedSchema,
                        true))
                .withOutputTags(outputTag, TupleTagList.of(errorTag)));

    result.get(outputTag).setRowSchema(expectedSchema);
    PCollection<Row> errorOutput =
        result.get(errorTag).setRowSchema(SpannerReadSchemaTransformProvider.ERROR_SCHEMA);

    PAssert.that(errorOutput)
        .satisfies(
            rows -> {
              if (!rows.iterator().hasNext()) {
                throw new AssertionError("Expected at least one error row but got none.");
              }

              Row errorRow = rows.iterator().next();
              String errorMsg = errorRow.getString("error");
              String rowString = errorRow.getString("row");

              assert errorMsg != null && errorMsg.contains("Field not found: id")
                  : "Missing expected error message. Got: " + errorMsg;
              assert rowString != null && rowString.contains("bad_value")
                  : "Row string does not contain expected content. Got: " + rowString;
              return null;
            });

    pipeline.run().waitUntilFinish();
  }

  private static final Schema KEY_SCHEMA = Schema.builder().addInt64Field("key").build();

  private static SpannerWriteSchemaTransformConfiguration.Builder writeConfig() {
    return SpannerWriteSchemaTransformConfiguration.builder()
        .setProjectId("test-project")
        .setInstanceId("test-instance")
        .setDatabaseId("test-database")
        .setTableId("test-table");
  }

  private static Row keyRow(long key) {
    return Row.withSchema(KEY_SCHEMA).addValue(key).build();
  }

  /** A fake Spanner database with one table, {@code test-table}, keyed by an INT64 column. */
  private static FakeServiceFactory fakeSpannerWithKeyTable() {
    FakeServiceFactory serviceFactory = new FakeServiceFactory();
    ReadOnlyTransaction tx = mock(ReadOnlyTransaction.class);
    when(serviceFactory.mockDatabaseClient().readOnlyTransaction()).thenReturn(tx);
    when(serviceFactory.mockInstance().getInstanceConfigId())
        .thenReturn(InstanceConfigId.of("test-project", "regional-us-central1"));
    SpannerIOWriteTest.preparePkMetadata(
        tx, Arrays.asList(SpannerIOWriteTest.pkMetadata("test-table", "key", "ASC")));
    SpannerIOWriteTest.prepareColumnMetadata(
        tx, Arrays.asList(SpannerIOWriteTest.columnMetadata("test-table", "key", "INT64", 1L)));
    return serviceFactory;
  }

  private static CommitResponse commitResponse(
      long mutationCount, Timestamp commitTimestamp, Timestamp snapshotTimestamp) {
    return OptionsImposter.createCommitResponse(
        com.google.spanner.v1.CommitResponse.newBuilder()
            .setCommitTimestamp(commitTimestamp.toProto())
            .setSnapshotTimestamp(snapshotTimestamp.toProto())
            .setCommitStats(
                com.google.spanner.v1.CommitResponse.CommitStats.newBuilder()
                    .setMutationCount(mutationCount)
                    .build())
            .build());
  }

  private static Row writeResultsRow(long mutationCount, Instant commit, Instant snapshot) {
    return Row.withSchema(SpannerWriteSchemaTransformProvider.WRITE_RESULTS_SCHEMA)
        .withFieldValue("mutation_count", mutationCount)
        .withFieldValue("commit_timestamp", commit)
        .withFieldValue("snapshot_timestamp", snapshot)
        .build();
  }

  @Test
  public void testWriteDefaultsLeaveSpannerIOWriteUnchanged() {
    SpannerSchemaTransformWrite transform = new SpannerSchemaTransformWrite(writeConfig().build());
    SpannerIO.Write write = transform.buildWrite();

    assertEquals(FailureMode.FAIL_FAST, write.getFailureMode());
    assertFalse(write.getCommitStats());
    SpannerConfig spannerConfig = write.getSpannerConfig();
    assertEquals(RpcPriority.MEDIUM, spannerConfig.getRpcPriority().get());
    assertNull(spannerConfig.getMaxCommitDelay());
    assertNull(spannerConfig.getTransactionTag());
    assertNull(spannerConfig.getExcludeTxnFromChangeStreams());

    // Batching, retries and the host keep SpannerIO's defaults.
    SpannerIO.Write defaults = SpannerIO.write();
    assertEquals(defaults.getBatchSizeBytes(), write.getBatchSizeBytes());
    assertEquals(defaults.getMaxNumMutations(), write.getMaxNumMutations());
    assertEquals(defaults.getMaxNumRows(), write.getMaxNumRows());
    assertFalse(write.getGroupingFactor().isPresent());
    SpannerConfig defaultConfig = defaults.getSpannerConfig();
    assertEquals(defaultConfig.getCommitDeadline().get(), spannerConfig.getCommitDeadline().get());
    assertEquals(
        defaultConfig.getMaxCumulativeBackoff().get(),
        spannerConfig.getMaxCumulativeBackoff().get());
    assertEquals(defaultConfig.getHost().get(), spannerConfig.getHost().get());
    assertNull(spannerConfig.getEmulatorHost());

    PCollectionRowTuple output =
        PCollectionRowTuple.of(
                "input", pipeline.apply(Create.of(keyRow(1L)).withRowSchema(KEY_SCHEMA)))
            .apply(transform);
    assertEquals(ImmutableSet.of("post-write"), output.getAll().keySet());
  }

  @Test
  public void testWriteOptionsAreAppliedToSpannerIOWrite() {
    SpannerIO.Write write =
        new SpannerSchemaTransformWrite(
                writeConfig()
                    .setPriority("low")
                    .setMaxCommitDelayMillis(50L)
                    .setTransactionTag("beam-write")
                    .setExcludeTxnFromChangeStreams(true)
                    .build())
            .buildWrite();

    SpannerConfig spannerConfig = write.getSpannerConfig();
    assertEquals(RpcPriority.LOW, spannerConfig.getRpcPriority().get());
    assertEquals(Duration.millis(50), spannerConfig.getMaxCommitDelay().get());
    assertEquals("beam-write", spannerConfig.getTransactionTag().get());
    assertEquals(true, spannerConfig.getExcludeTxnFromChangeStreams().get());
    assertFalse(write.getCommitStats());

    assertEquals(
        RpcPriority.HIGH,
        new SpannerSchemaTransformWrite(writeConfig().setPriority("HIGH").build())
            .buildWrite()
            .getSpannerConfig()
            .getRpcPriority()
            .get());
  }

  @Test
  public void testWriteBatchingRetryAndHostOptionsAreAppliedToSpannerIOWrite() {
    SpannerIO.Write write =
        new SpannerSchemaTransformWrite(
                writeConfig()
                    .setMaxBatchSizeBytes(2048L)
                    .setMaxNumberMutations(300L)
                    .setMaxNumberRows(20L)
                    .setGroupingFactor(5L)
                    .setCommitDeadlineSeconds(30L)
                    .setMaxCumulativeBackoffSeconds(120L)
                    .setHost("https://spanner.example.com")
                    .setEmulatorHost("localhost:9010")
                    .build())
            .buildWrite();

    assertEquals(2048L, write.getBatchSizeBytes());
    assertEquals(300L, write.getMaxNumMutations());
    assertEquals(20L, write.getMaxNumRows());
    assertEquals(5, write.getGroupingFactor().getAsInt());
    SpannerConfig spannerConfig = write.getSpannerConfig();
    assertEquals(Duration.standardSeconds(30), spannerConfig.getCommitDeadline().get());
    assertEquals(Duration.standardMinutes(2), spannerConfig.getMaxCumulativeBackoff().get());
    assertEquals("https://spanner.example.com", spannerConfig.getHost().get());
    assertEquals("localhost:9010", spannerConfig.getEmulatorHost().get());
  }

  @Test
  public void testWriteBatchingRetryAndHostOptionValidation() {
    // Limits of 0 are allowed: they turn off batching.
    writeConfig()
        .setMaxBatchSizeBytes(0L)
        .setMaxNumberMutations(0L)
        .setMaxNumberRows(0L)
        .setGroupingFactor(1L)
        .setCommitDeadlineSeconds(1L)
        .setMaxCumulativeBackoffSeconds(1L)
        .setHost("")
        .setEmulatorHost("")
        .build()
        .validate();

    assertInvalidWriteConfig(
        writeConfig().setMaxBatchSizeBytes(-1L), "max_batch_size_bytes must not be negative");
    assertInvalidWriteConfig(
        writeConfig().setMaxNumberMutations(-1L), "max_number_mutations must not be negative");
    assertInvalidWriteConfig(
        writeConfig().setMaxNumberRows(-1L), "max_number_rows must not be negative");
    assertInvalidWriteConfig(
        writeConfig().setGroupingFactor(0L), "grouping_factor must be between 1 and");
    assertInvalidWriteConfig(
        writeConfig().setGroupingFactor(Integer.MAX_VALUE + 1L),
        "grouping_factor must be between 1 and");
    assertInvalidWriteConfig(
        writeConfig().setCommitDeadlineSeconds(0L), "commit_deadline_seconds must be positive");
    assertInvalidWriteConfig(
        writeConfig().setMaxCumulativeBackoffSeconds(0L),
        "max_cumulative_backoff_seconds must be positive");

    // The transform validates its configuration when it's built.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new SpannerWriteSchemaTransformProvider()
                .from(writeConfig().setMaxNumberRows(-5L).build()));
  }

  private static void assertInvalidWriteConfig(
      SpannerWriteSchemaTransformConfiguration.Builder config, String expectedMessage) {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> config.build().validate());
    assertTrue(e.getMessage(), e.getMessage().contains(expectedMessage));
  }

  @Test
  public void testWriteWithBatchingTurnedOffCommitsEachRowSeparately() {
    FakeServiceFactory serviceFactory = fakeSpannerWithKeyTable();
    Timestamp commitTimestamp = Timestamp.ofTimeSecondsAndNanos(1700000000L, 0);
    when(serviceFactory
            .mockDatabaseClient()
            .writeAtLeastOnceWithOptions(
                any(), any(ReadQueryUpdateTransactionOption.class), eq(Options.commitStats())))
        .thenReturn(commitResponse(1L, commitTimestamp, commitTimestamp));

    SpannerSchemaTransformWrite transform =
        new SpannerSchemaTransformWrite(
            writeConfig().setEmitWriteResults(true).setMaxNumberRows(1L).build());
    transform.setServiceFactory(serviceFactory);

    // One input element expands to three rows, so they reach the write in the same bundle, where
    // SpannerIO would batch them together if batching were on.
    PCollection<Row> rows =
        pipeline
            .apply(Create.of(3L))
            .apply(
                FlatMapElements.into(TypeDescriptors.rows())
                    .via(
                        (Long n) ->
                            LongStream.rangeClosed(1, n)
                                .mapToObj(SpannerSchemaTransformProviderTest::keyRow)
                                .collect(Collectors.toList())))
            .setRowSchema(KEY_SCHEMA);
    PCollectionRowTuple output = PCollectionRowTuple.of("input", rows).apply(transform);

    Row writeResult =
        writeResultsRow(1L, Instant.ofEpochSecond(1700000000L), Instant.ofEpochSecond(1700000000L));
    PAssert.that(output.get("write_results"))
        .containsInAnyOrder(writeResult, writeResult, writeResult);
    pipeline.run().waitUntilFinish();

    // Each row was committed on its own.
    @SuppressWarnings("unchecked")
    ArgumentCaptor<Iterable<Mutation>> batches = ArgumentCaptor.forClass(Iterable.class);
    verify(serviceFactory.mockDatabaseClient(), times(3))
        .writeAtLeastOnceWithOptions(
            batches.capture(),
            any(ReadQueryUpdateTransactionOption.class),
            eq(Options.commitStats()));
    List<Long> committedKeys = Lists.newArrayList();
    for (Iterable<Mutation> batch : batches.getAllValues()) {
      List<Mutation> mutations = Lists.newArrayList(batch);
      assertEquals(1, mutations.size());
      committedKeys.add(mutations.get(0).asMap().get("key").getInt64());
    }
    assertEquals(ImmutableSet.of(1L, 2L, 3L), ImmutableSet.copyOf(committedKeys));
  }

  @Test
  public void testWriteEmitsWriteResults() {
    FakeServiceFactory serviceFactory = fakeSpannerWithKeyTable();
    // Spanner commit timestamps have microsecond granularity, but snapshot timestamps can carry
    // nanoseconds, which the MicrosInstant fields truncate.
    Timestamp commitTimestamp = Timestamp.ofTimeSecondsAndNanos(1700000000L, 123_456_000);
    Timestamp snapshotTimestamp = Timestamp.ofTimeSecondsAndNanos(1699999990L, 654_321_987);
    when(serviceFactory
            .mockDatabaseClient()
            .writeAtLeastOnceWithOptions(
                any(), any(ReadQueryUpdateTransactionOption.class), eq(Options.commitStats())))
        .thenReturn(commitResponse(1L, commitTimestamp, snapshotTimestamp));

    SpannerSchemaTransformWrite transform =
        new SpannerSchemaTransformWrite(writeConfig().setEmitWriteResults(true).build());
    transform.setServiceFactory(serviceFactory);
    assertTrue(transform.buildWrite().getCommitStats());

    PCollectionRowTuple output =
        PCollectionRowTuple.of(
                "input", pipeline.apply(Create.of(keyRow(1L)).withRowSchema(KEY_SCHEMA)))
            .apply(transform);

    assertEquals(ImmutableSet.of("post-write", "write_results"), output.getAll().keySet());
    assertEquals(
        SpannerWriteSchemaTransformProvider.WRITE_RESULTS_SCHEMA,
        output.get("write_results").getSchema());
    PAssert.that(output.get("write_results"))
        .containsInAnyOrder(
            writeResultsRow(
                1L,
                Instant.ofEpochSecond(1700000000L, 123_456_000),
                Instant.ofEpochSecond(1699999990L, 654_321_000)));
    pipeline.run().waitUntilFinish();

    verify(serviceFactory.mockDatabaseClient(), times(1))
        .writeAtLeastOnceWithOptions(
            any(), any(ReadQueryUpdateTransactionOption.class), eq(Options.commitStats()));
  }

  @Test
  public void testWriteEmitsWriteResultsAndErrorsTogether() {
    FakeServiceFactory serviceFactory = fakeSpannerWithKeyTable();
    Timestamp commitTimestamp = Timestamp.ofTimeSecondsAndNanos(1700000000L, 1_000);
    Timestamp snapshotTimestamp = Timestamp.ofTimeSecondsAndNanos(1699999990L, 2_000);
    // Writes fail for any batch that contains key 2, and succeed otherwise. With
    // REPORT_FAILURES, a failed batch is retried one mutation group at a time, so key 1 is
    // committed exactly once whether or not it was batched with key 2.
    when(serviceFactory
            .mockDatabaseClient()
            .writeAtLeastOnceWithOptions(
                any(), any(ReadQueryUpdateTransactionOption.class), eq(Options.commitStats())))
        .thenAnswer(
            invocation -> {
              Iterable<Mutation> mutations = invocation.getArgument(0);
              for (Mutation mutation : mutations) {
                if (mutation.asMap().get("key").getInt64() == 2L) {
                  throw SpannerExceptionFactory.newSpannerException(
                      ErrorCode.ALREADY_EXISTS, "simulated failure");
                }
              }
              return commitResponse(1L, commitTimestamp, snapshotTimestamp);
            });

    SpannerSchemaTransformWrite transform =
        new SpannerSchemaTransformWrite(
            writeConfig()
                .setEmitWriteResults(true)
                .setErrorHandling(ErrorHandling.builder().setOutput("my_errors").build())
                .build());
    transform.setServiceFactory(serviceFactory);
    SpannerIO.Write write = transform.buildWrite();
    assertTrue(write.getCommitStats());
    assertEquals(FailureMode.REPORT_FAILURES, write.getFailureMode());

    PCollectionRowTuple output =
        PCollectionRowTuple.of(
                "input",
                pipeline.apply(Create.of(keyRow(1L), keyRow(2L)).withRowSchema(KEY_SCHEMA)))
            .apply(transform);

    assertEquals(
        ImmutableSet.of("post-write", "write_results", "my_errors"), output.getAll().keySet());
    PAssert.that(output.get("write_results"))
        .containsInAnyOrder(
            writeResultsRow(
                1L,
                Instant.ofEpochSecond(1700000000L, 1_000),
                Instant.ofEpochSecond(1699999990L, 2_000)));
    Schema errorSchema = ErrorHandling.errorSchema(KEY_SCHEMA);
    PAssert.that(output.get("my_errors"))
        .containsInAnyOrder(
            Row.withSchema(errorSchema)
                .withFieldValue(
                    "error_message",
                    "INSERT_OR_UPDATE operation failed at instance: test-instance, "
                        + "database: test-database, table: test-table")
                .withFieldValue("failed_row", keyRow(2L))
                .build());
    pipeline.run().waitUntilFinish();
  }

  @Test
  public void testWriteResultsRowTruncatesTimestampsToMicros() throws Exception {
    Row row =
        SpannerSchemaTransformWrite.writeResultsToRow(
            WriteResults.create(
                3L,
                Timestamp.ofTimeSecondsAndNanos(1700000000L, 123_456_789),
                Timestamp.ofTimeSecondsAndNanos(1699999990L, 1)));

    Row expected =
        writeResultsRow(
            3L,
            Instant.ofEpochSecond(1700000000L, 123_456_000),
            Instant.ofEpochSecond(1699999990L));
    assertEquals(expected, row);
    // MicrosInstant rejects sub-microsecond values when the row is encoded.
    assertEquals(
        expected,
        CoderUtils.clone(
            RowCoder.of(SpannerWriteSchemaTransformProvider.WRITE_RESULTS_SCHEMA), row));
  }

  @Test
  public void testWriteResultsRowWithoutTimestamps() {
    assertEquals(
        writeResultsRow(0L, null, null),
        SpannerSchemaTransformWrite.writeResultsToRow(WriteResults.create(0L, null, null)));
  }
}
