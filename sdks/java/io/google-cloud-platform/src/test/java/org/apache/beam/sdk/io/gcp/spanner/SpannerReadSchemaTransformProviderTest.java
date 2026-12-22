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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.Timestamp;
import com.google.cloud.spanner.BatchReadOnlyTransaction;
import com.google.cloud.spanner.BatchTransactionId;
import com.google.cloud.spanner.FakeBatchTransactionId;
import com.google.cloud.spanner.FakePartitionFactory;
import com.google.cloud.spanner.Options.ReadAndQueryOption;
import com.google.cloud.spanner.Options.ReadQueryUpdateTransactionOption;
import com.google.cloud.spanner.Partition;
import com.google.cloud.spanner.PartitionOptions;
import com.google.cloud.spanner.ReadContext;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.ResultSets;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.TimestampBound;
import com.google.cloud.spanner.Type;
import com.google.protobuf.ByteString;
import com.google.spanner.v1.ResultSetMetadata;
import com.google.spanner.v1.StructType;
import com.google.spanner.v1.TypeCode;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.beam.sdk.io.gcp.spanner.SpannerReadSchemaTransformProvider.SpannerReadSchemaTransformConfiguration;
import org.apache.beam.sdk.io.gcp.spanner.SpannerReadSchemaTransformProvider.SpannerSchemaTransformRead;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for the timestamp bound and host options of {@link SpannerReadSchemaTransformProvider}. */
@RunWith(JUnit4.class)
public class SpannerReadSchemaTransformProviderTest {

  private static final String QUERY = "SELECT id, name FROM users";
  private static final String READ_TIMESTAMP = "2024-05-06T07:08:09.123456Z";

  @Rule
  public final transient TestPipeline pipeline =
      TestPipeline.create().enableAbandonedNodeEnforcement(false);

  private static SpannerReadSchemaTransformConfiguration.Builder queryConfig() {
    return SpannerReadSchemaTransformConfiguration.builder()
        .setProjectId("test-project")
        .setInstanceId("test-instance")
        .setDatabaseId("test-database")
        .setQuery(QUERY);
  }

  private static SpannerIO.Read buildRead(SpannerReadSchemaTransformConfiguration configuration) {
    return ((SpannerSchemaTransformRead)
            new SpannerReadSchemaTransformProvider().from(configuration))
        .buildRead();
  }

  private static void assertInvalid(
      SpannerReadSchemaTransformConfiguration.Builder builder, String expectedMessage) {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> builder.build().validate());
    assertThat(e.getMessage(), containsString(expectedMessage));
  }

  @Test
  public void testDefaultsAreUnchanged() {
    SpannerIO.Read read = buildRead(queryConfig().build());

    assertEquals(TimestampBound.strong(), read.getTimestampBound());
    assertEquals("https://batch-spanner.googleapis.com/", read.getSpannerConfig().getHost().get());
    assertNull(read.getSpannerConfig().getEmulatorHost());
  }

  @Test
  public void testReadTimestamp() {
    SpannerIO.Read read =
        buildRead(
            queryConfig()
                .setTimestampBoundMode("READ_TIMESTAMP")
                .setReadTimestamp(READ_TIMESTAMP)
                .build());

    assertEquals(
        TimestampBound.ofReadTimestamp(Timestamp.parseTimestamp(READ_TIMESTAMP)),
        read.getTimestampBound());
  }

  @Test
  public void testExactStalenessIsCaseInsensitive() {
    SpannerIO.Read read =
        buildRead(
            queryConfig()
                .setTimestampBoundMode("exact_staleness")
                .setStaleness(15L)
                .setTimeUnit("seconds")
                .build());

    assertEquals(TimestampBound.ofExactStaleness(15, TimeUnit.SECONDS), read.getTimestampBound());
  }

  @Test
  public void testStrong() {
    SpannerIO.Read read = buildRead(queryConfig().setTimestampBoundMode("STRONG").build());

    assertEquals(TimestampBound.strong(), read.getTimestampBound());
  }

  @Test
  public void testHostAndEmulatorHost() {
    SpannerIO.Read read =
        buildRead(
            queryConfig()
                .setHost("https://spanner.example.com")
                .setEmulatorHost("localhost:9010")
                .build());

    assertEquals("https://spanner.example.com", read.getSpannerConfig().getHost().get());
    assertEquals("localhost:9010", read.getSpannerConfig().getEmulatorHost().get());
  }

  @Test
  public void testTimestampBoundValidation() {
    assertInvalid(
        queryConfig().setReadTimestamp(READ_TIMESTAMP),
        "timestamp_bound_mode must be set when read_timestamp, staleness or time_unit is set");
    assertInvalid(
        queryConfig().setStaleness(15L).setTimeUnit("SECONDS"),
        "timestamp_bound_mode must be set when read_timestamp, staleness or time_unit is set");
    assertInvalid(
        queryConfig().setTimestampBoundMode("LATEST"),
        "timestamp_bound_mode must be one of STRONG, READ_TIMESTAMP or EXACT_STALENESS, "
            + "but was 'LATEST'");
    assertInvalid(
        queryConfig().setTimestampBoundMode("STRONG").setReadTimestamp(READ_TIMESTAMP),
        "read_timestamp, staleness and time_unit must not be set when timestamp_bound_mode is "
            + "STRONG");
    assertInvalid(
        queryConfig().setTimestampBoundMode("READ_TIMESTAMP"),
        "read_timestamp must be set when timestamp_bound_mode is READ_TIMESTAMP");
    assertInvalid(
        queryConfig()
            .setTimestampBoundMode("READ_TIMESTAMP")
            .setReadTimestamp(READ_TIMESTAMP)
            .setStaleness(15L),
        "staleness and time_unit must not be set when timestamp_bound_mode is READ_TIMESTAMP");
    assertInvalid(
        queryConfig().setTimestampBoundMode("READ_TIMESTAMP").setReadTimestamp("yesterday"),
        "read_timestamp must be an RFC 3339 timestamp, for example 2024-01-01T00:00:00Z, but "
            + "was 'yesterday'");
    assertInvalid(
        queryConfig().setTimestampBoundMode("EXACT_STALENESS").setTimeUnit("SECONDS"),
        "staleness and time_unit must be set when timestamp_bound_mode is EXACT_STALENESS");
    assertInvalid(
        queryConfig().setTimestampBoundMode("EXACT_STALENESS").setStaleness(15L),
        "staleness and time_unit must be set when timestamp_bound_mode is EXACT_STALENESS");
    assertInvalid(
        queryConfig()
            .setTimestampBoundMode("EXACT_STALENESS")
            .setStaleness(15L)
            .setTimeUnit("SECONDS")
            .setReadTimestamp(READ_TIMESTAMP),
        "read_timestamp must not be set when timestamp_bound_mode is EXACT_STALENESS");
    assertInvalid(
        queryConfig()
            .setTimestampBoundMode("EXACT_STALENESS")
            .setStaleness(-1L)
            .setTimeUnit("SECONDS"),
        "staleness must not be negative, but was -1");
    assertInvalid(
        queryConfig()
            .setTimestampBoundMode("EXACT_STALENESS")
            .setStaleness(15L)
            .setTimeUnit("FORTNIGHTS"),
        "time_unit must be one of NANOSECONDS, MICROSECONDS, MILLISECONDS, SECONDS, MINUTES, "
            + "HOURS or DAYS, but was 'FORTNIGHTS'");
    assertInvalid(
        queryConfig()
            .setTimestampBoundMode("MAX_STALENESS")
            .setStaleness(15L)
            .setTimeUnit("SECONDS"),
        "timestamp_bound_mode MAX_STALENESS is not supported");
    assertInvalid(
        queryConfig().setTimestampBoundMode("MIN_READ_TIMESTAMP").setReadTimestamp(READ_TIMESTAMP),
        "timestamp_bound_mode MIN_READ_TIMESTAMP is not supported");
  }

  @Test
  public void testProviderRejectsInvalidTimestampBound() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new SpannerReadSchemaTransformProvider()
                .from(queryConfig().setTimestampBoundMode("MAX_STALENESS").build()));
  }

  /**
   * Runs a query read at a read timestamp against fake Spanner clients. The fake batch client only
   * returns a transaction for the expected timestamp bound, so the read fails if the configured
   * bound doesn't reach the transaction.
   */
  @Test
  public void testReadAtTimestampUsesTimestampBound() {
    FakeServiceFactory serviceFactory = new FakeServiceFactory();
    TimestampBound expectedBound =
        TimestampBound.ofReadTimestamp(Timestamp.parseTimestamp(READ_TIMESTAMP));

    // Schema inference at construction analyzes the query.
    ReadContext schemaReadContext = mock(ReadContext.class);
    ResultSet planResultSet = mock(ResultSet.class);
    when(serviceFactory.mockDatabaseClient().singleUse()).thenReturn(schemaReadContext);
    when(schemaReadContext.analyzeQuery(Statement.of(QUERY), ReadContext.QueryAnalyzeMode.PLAN))
        .thenReturn(planResultSet);
    when(planResultSet.next()).thenReturn(false);
    when(planResultSet.getMetadata())
        .thenReturn(
            ResultSetMetadata.newBuilder()
                .setRowType(
                    StructType.newBuilder()
                        .addFields(structField("id", TypeCode.INT64))
                        .addFields(structField("name", TypeCode.STRING)))
                .build());

    // The partitioned read only works in a transaction created with the expected bound.
    BatchReadOnlyTransaction batchTx = mock(BatchReadOnlyTransaction.class);
    when(batchTx.getBatchTransactionId()).thenReturn(new FakeBatchTransactionId("readAtTimestamp"));
    when(serviceFactory.mockBatchClient().batchReadOnlyTransaction(expectedBound))
        .thenReturn(batchTx);
    when(serviceFactory.mockBatchClient().batchReadOnlyTransaction(any(BatchTransactionId.class)))
        .thenReturn(batchTx);
    Partition partition =
        FakePartitionFactory.createFakeQueryPartition(ByteString.copyFromUtf8("one"));
    when(batchTx.partitionQuery(
            any(PartitionOptions.class),
            eq(Statement.of(QUERY)),
            any(ReadQueryUpdateTransactionOption.class),
            any(ReadAndQueryOption.class)))
        .thenReturn(Arrays.asList(partition));
    Type rowType =
        Type.struct(
            Type.StructField.of("id", Type.int64()), Type.StructField.of("name", Type.string()));
    List<Struct> rows =
        Arrays.asList(
            Struct.newBuilder().set("id").to(1L).set("name").to("Alice").build(),
            Struct.newBuilder().set("id").to(2L).set("name").to("Bob").build());
    when(batchTx.execute(any(Partition.class))).thenReturn(ResultSets.forRows(rowType, rows));

    SpannerSchemaTransformRead transform =
        (SpannerSchemaTransformRead)
            new SpannerReadSchemaTransformProvider()
                .from(
                    queryConfig()
                        .setTimestampBoundMode("READ_TIMESTAMP")
                        .setReadTimestamp(READ_TIMESTAMP)
                        .build());
    transform.setServiceFactory(serviceFactory);

    PCollection<Row> output = PCollectionRowTuple.empty(pipeline).apply(transform).get("output");

    Schema schema =
        Schema.builder()
            .addNullableField("id", Schema.FieldType.INT64)
            .addNullableField("name", Schema.FieldType.STRING)
            .build();
    PAssert.that(output)
        .containsInAnyOrder(
            Row.withSchema(schema).addValues(1L, "Alice").build(),
            Row.withSchema(schema).addValues(2L, "Bob").build());
    pipeline.run().waitUntilFinish();
  }

  private static StructType.Field structField(String name, TypeCode typeCode) {
    return StructType.Field.newBuilder()
        .setName(name)
        .setType(com.google.spanner.v1.Type.newBuilder().setCode(typeCode))
        .build();
  }
}
