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

import static org.apache.beam.sdk.io.gcp.spanner.changestreams.ChangeStreamsConstants.DEFAULT_REAL_TIME_CHECKPOINT_INTERVAL;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.StatusCode.Code;
import com.google.auth.Credentials;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.DatabaseAdminClient;
import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Options.RpcPriority;
import com.google.cloud.spanner.ReadOnlyTransaction;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Statement;
import com.google.common.collect.ImmutableSet;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.gcp.auth.TestCredential;
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.MetadataSpannerConfigFactory;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.dao.DaoFactory;
import org.apache.beam.sdk.io.gcp.spanner.changestreams.dao.PartitionMetadataTableNames;
import org.apache.beam.sdk.options.ValueProvider.StaticValueProvider;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.util.SerializableUtils;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

@RunWith(Enclosed.class)
public class SpannerIOReadChangeStreamTest {

  private static final String TEST_PROJECT = "my-project";
  private static final String TEST_INSTANCE = "my-instance";
  private static final String TEST_DATABASE = "my-database";
  private static final String TEST_METADATA_INSTANCE = "my-metadata-instance";
  private static final String TEST_METADATA_DATABASE = "my-metadata-database";
  private static final String TEST_METADATA_TABLE = "my-metadata-table";
  private static final String TEST_CHANGE_STREAM = "my-change-stream";
  private static final List<String> TEST_CHANGE_STREAM_TVF_NAME_LIST = Arrays.asList();

  /** Basic configuration tests using standard JUnit4. */
  @RunWith(JUnit4.class)
  public static class ConfigurationTests {
    @Rule public final transient TestPipeline testPipeline = TestPipeline.create();
    private SpannerConfig spannerConfig;
    private SpannerIO.ReadChangeStream readChangeStream;

    @Before
    public void setUp() {
      spannerConfig =
          SpannerConfig.create()
              .withProjectId(TEST_PROJECT)
              .withInstanceId(TEST_INSTANCE)
              .withDatabaseId(TEST_DATABASE);

      readChangeStream =
          SpannerIO.readChangeStream()
              .withSpannerConfig(spannerConfig)
              .withChangeStreamName(TEST_CHANGE_STREAM)
              .withMetadataInstance(TEST_METADATA_INSTANCE)
              .withMetadataDatabase(TEST_METADATA_DATABASE)
              .withMetadataTable(TEST_METADATA_TABLE)
              .withTvfNameList(TEST_CHANGE_STREAM_TVF_NAME_LIST)
              .withRpcPriority(RpcPriority.MEDIUM)
              .withInclusiveStartAt(Timestamp.now());
    }

    @Test
    public void testSetPipelineCredential() {
      TestCredential testCredential = new TestCredential();
      // Set the credential in the pipeline options.
      testPipeline.getOptions().as(GcpOptions.class).setGcpCredential(testCredential);
      SpannerConfig changeStreamSpannerConfig = readChangeStream.buildChangeStreamSpannerConfig();
      SpannerConfig metadataSpannerConfig =
          MetadataSpannerConfigFactory.create(
              changeStreamSpannerConfig, TEST_METADATA_INSTANCE, TEST_METADATA_DATABASE);
      assertNull(changeStreamSpannerConfig.getCredentials());
      assertNull(metadataSpannerConfig.getCredentials());

      SpannerConfig changeStreamSpannerConfigWithCredential =
          SpannerIO.buildSpannerConfigWithCredential(
              changeStreamSpannerConfig, testPipeline.getOptions());
      SpannerConfig metadataSpannerConfigWithCredential =
          SpannerIO.buildSpannerConfigWithCredential(
              metadataSpannerConfig, testPipeline.getOptions());
      assertEquals(testCredential, changeStreamSpannerConfigWithCredential.getCredentials().get());
      assertEquals(testCredential, metadataSpannerConfigWithCredential.getCredentials().get());
    }

    @Test
    public void testSetSpannerConfigCredential() {
      TestCredential testCredential = new TestCredential();
      // Set the credential in the SpannerConfig.
      spannerConfig = spannerConfig.withCredentials(testCredential);
      readChangeStream = readChangeStream.withSpannerConfig(spannerConfig);
      SpannerConfig changeStreamSpannerConfig = readChangeStream.buildChangeStreamSpannerConfig();
      SpannerConfig metadataSpannerConfig =
          MetadataSpannerConfigFactory.create(
              changeStreamSpannerConfig, TEST_METADATA_INSTANCE, TEST_METADATA_DATABASE);
      assertEquals(testCredential, changeStreamSpannerConfig.getCredentials().get());
      assertEquals(testCredential, metadataSpannerConfig.getCredentials().get());

      SpannerConfig changeStreamSpannerConfigWithCredential =
          SpannerIO.buildSpannerConfigWithCredential(
              changeStreamSpannerConfig, testPipeline.getOptions());
      SpannerConfig metadataSpannerConfigWithCredential =
          SpannerIO.buildSpannerConfigWithCredential(
              metadataSpannerConfig, testPipeline.getOptions());
      assertEquals(testCredential, changeStreamSpannerConfigWithCredential.getCredentials().get());
      assertEquals(testCredential, metadataSpannerConfigWithCredential.getCredentials().get());
    }

    @Test
    public void testWithDefaultCredential() {
      // Get the default credential, without setting any credentials in the pipeline
      // options or SpannerConfig.
      Credentials defaultCredential =
          testPipeline.getOptions().as(GcpOptions.class).getGcpCredential();
      SpannerConfig changeStreamSpannerConfig = readChangeStream.buildChangeStreamSpannerConfig();
      SpannerConfig metadataSpannerConfig =
          MetadataSpannerConfigFactory.create(
              changeStreamSpannerConfig, TEST_METADATA_INSTANCE, TEST_METADATA_DATABASE);
      assertNull(changeStreamSpannerConfig.getCredentials());
      assertNull(metadataSpannerConfig.getCredentials());

      SpannerConfig changeStreamSpannerConfigWithCredential =
          SpannerIO.buildSpannerConfigWithCredential(
              changeStreamSpannerConfig, testPipeline.getOptions());
      SpannerConfig metadataSpannerConfigWithCredential =
          SpannerIO.buildSpannerConfigWithCredential(
              metadataSpannerConfig, testPipeline.getOptions());
      assertEquals(
          defaultCredential, changeStreamSpannerConfigWithCredential.getCredentials().get());
      assertEquals(defaultCredential, metadataSpannerConfigWithCredential.getCredentials().get());
    }

    @Test
    public void testSetDirectedReadOptions() {
      String directedReadString =
          "{\"includeReplicas\":{\"replicaSelections\":[{\"location\":\"us-central1\",\"type\":\"READ_ONLY\"}]}}";
      readChangeStream = readChangeStream.withDirectedReadOptions(directedReadString);
      SpannerConfig changeStreamSpannerConfig = readChangeStream.buildChangeStreamSpannerConfig();
      assertEquals(
          "us-central1",
          changeStreamSpannerConfig
              .getDirectedReadOptions()
              .get()
              .getIncludeReplicas()
              .getReplicaSelections(0)
              .getLocation());
    }

    @Test
    public void testDefaultRetrySettings() {
      assertNull(spannerConfig.getRetryableCodes());
      assertNull(spannerConfig.getExecuteStreamingSqlRetrySettings());
      SpannerConfig changeStreamSpannerConfig = readChangeStream.buildChangeStreamSpannerConfig();
      SpannerConfig metadataSpannerConfig =
          MetadataSpannerConfigFactory.create(
              changeStreamSpannerConfig, TEST_METADATA_INSTANCE, TEST_METADATA_DATABASE);
      ImmutableSet<Code> expectedRetryableCodes = ImmutableSet.of(Code.UNAVAILABLE, Code.ABORTED);
      RetrySettings expectedRetrySettings =
          RetrySettings.newBuilder()
              .setTotalTimeout(org.threeten.bp.Duration.ofMinutes(5))
              .setInitialRpcTimeout(org.threeten.bp.Duration.ofMinutes(5))
              .setMaxRpcTimeout(org.threeten.bp.Duration.ofMinutes(5))
              .build();
      assertEquals(expectedRetryableCodes, changeStreamSpannerConfig.getRetryableCodes());
      assertEquals(ImmutableSet.of(Code.UNAVAILABLE), metadataSpannerConfig.getRetryableCodes());
      assertEquals(
          expectedRetrySettings, changeStreamSpannerConfig.getExecuteStreamingSqlRetrySettings());
      assertEquals(
          expectedRetrySettings, metadataSpannerConfig.getExecuteStreamingSqlRetrySettings());
    }

    @Test
    public void testCustomRetrySettings() {
      ImmutableSet<Code> customRetryableCodes = ImmutableSet.of(Code.UNAVAILABLE);
      RetrySettings customRetrySettings =
          RetrySettings.newBuilder()
              .setTotalTimeout(org.threeten.bp.Duration.ofMinutes(10))
              .setInitialRpcTimeout(org.threeten.bp.Duration.ofMinutes(10))
              .setMaxRpcTimeout(org.threeten.bp.Duration.ofMinutes(10))
              .build();
      spannerConfig =
          spannerConfig
              .withRetryableCodes(customRetryableCodes)
              .withExecuteStreamingSqlRetrySettings(customRetrySettings);
      readChangeStream = readChangeStream.withSpannerConfig(spannerConfig);
      SpannerConfig changeStreamSpannerConfig = readChangeStream.buildChangeStreamSpannerConfig();
      SpannerConfig metadataSpannerConfig =
          MetadataSpannerConfigFactory.create(
              changeStreamSpannerConfig, TEST_METADATA_INSTANCE, TEST_METADATA_DATABASE);
      assertEquals(customRetryableCodes, changeStreamSpannerConfig.getRetryableCodes());
      assertEquals(customRetryableCodes, metadataSpannerConfig.getRetryableCodes());
      assertEquals(
          customRetrySettings, changeStreamSpannerConfig.getExecuteStreamingSqlRetrySettings());
      assertEquals(
          customRetrySettings, metadataSpannerConfig.getExecuteStreamingSqlRetrySettings());
    }
  }

  /** Parameterized tests for Dialect and Partition Mode combinations. */
  @RunWith(Parameterized.class)
  public static class PartitionModeTests {

    @Parameters(name = "{index}: dialect={0}, mode={1}, expected={2}")
    public static Collection<Object[]> data() {
      return Arrays.asList(
          new Object[][] {
            {Dialect.GOOGLE_STANDARD_SQL, "MUTABLE_KEY_RANGE", true},
            {Dialect.GOOGLE_STANDARD_SQL, "IMMUTABLE_KEY_RANGE", false},
            {Dialect.GOOGLE_STANDARD_SQL, "", false}, // Empty string case
            {Dialect.POSTGRESQL, "MUTABLE_KEY_RANGE", true},
            {Dialect.POSTGRESQL, "IMMUTABLE_KEY_RANGE", false},
            {Dialect.POSTGRESQL, "", false}
          });
    }

    @Parameter(0)
    public Dialect dialect;

    @Parameter(1)
    public String partitionMode;

    @Parameter(2)
    public boolean expected;

    @Test
    public void testIsMutableChangeStream() {
      DatabaseClient databaseClient = mock(DatabaseClient.class);
      ReadOnlyTransaction transaction = mock(ReadOnlyTransaction.class);
      ResultSet resultSet = mock(ResultSet.class);

      when(databaseClient.readOnlyTransaction()).thenReturn(transaction);
      when(transaction.executeQuery(any(Statement.class))).thenReturn(resultSet);

      // Handle the different return values for the mock ResultSet
      if (partitionMode.isEmpty()) {
        // If the partition mode is empty (e.g., the option is not set in Spanner),
        // simulate an empty result set by having next() return false immediately.
        when(resultSet.next()).thenReturn(false); // No row returned
      } else {
        // If a partition mode exists, simulate a result set containing exactly one row.
        // next() returns true for the first call (row exists) and false for the second (end of
        // stream).
        when(resultSet.next()).thenReturn(true).thenReturn(false);
        // When getString(0) is called to retrieve the 'option_value' column from the row,
        // return the specified partitionMode string (e.g., "MUTABLE_KEY_RANGE").
        when(resultSet.getString(0)).thenReturn(partitionMode);
      }

      boolean actual = SpannerIO.isMutableChangeStream(databaseClient, dialect, TEST_CHANGE_STREAM);
      assertEquals(expected, actual);

      // Verify SQL Syntax: Captures the statement to check for dialect-specific
      // syntax
      ArgumentCaptor<Statement> statementCaptor = ArgumentCaptor.forClass(Statement.class);
      verify(transaction).executeQuery(statementCaptor.capture());
      String sql = statementCaptor.getValue().getSql();

      // Ensure the SQL uses the correct parameter placeholder syntax for the given dialect.
      // Different dialects have different requirements for how parameters are bound in queries.
      if (dialect == Dialect.POSTGRESQL) {
        // PostgreSQL-dialect Spanner databases use positional parameters (e.g., $1, $2)
        assertTrue("PostgreSQL SQL should use $1", sql.contains("$1"));
      } else {
        // Google Standard SQL-dialect Spanner databases use named parameters (e.g.,
        // @changeStreamName)
        assertTrue("GoogleSQL SQL should use @changeStreamName", sql.contains("@changeStreamName"));
      }
    }
  }

  /** Tests for quote escaping. */
  @RunWith(JUnit4.class)
  public static class QuoteEscapingTests {

    @Test
    public void testEscapeQuotes() {
      assertEquals("my_string", SpannerIO.escapeQuotes("'my_string'"));
      assertEquals("my_string", SpannerIO.escapeQuotes("`my_string`"));
      assertEquals("my_string", SpannerIO.escapeQuotes("\"my_string\""));
    }
  }

  /** Tests for TVF existence validation. */
  @RunWith(JUnit4.class)
  public static class TvfExistenceTests {

    @Test
    public void testCheckTvfExistence_Success() {
      DatabaseClient databaseClient = mock(DatabaseClient.class);
      ReadOnlyTransaction transaction = mock(ReadOnlyTransaction.class);
      ResultSet resultSet = mock(ResultSet.class);

      when(databaseClient.readOnlyTransaction()).thenReturn(transaction);
      when(transaction.executeQuery(any(Statement.class))).thenReturn(resultSet);
      when(resultSet.next()).thenReturn(true).thenReturn(true).thenReturn(false);
      when(resultSet.getString(0)).thenReturn("tvf1").thenReturn("tvf2");

      SpannerIO.checkTvfExistence(databaseClient, Arrays.asList("tvf1", "tvf2"));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testCheckTvfExistence_CaseInsensitive() {
      DatabaseClient databaseClient = mock(DatabaseClient.class);
      ReadOnlyTransaction transaction = mock(ReadOnlyTransaction.class);
      ResultSet resultSet = mock(ResultSet.class);

      when(databaseClient.readOnlyTransaction()).thenReturn(transaction);
      when(transaction.executeQuery(any(Statement.class))).thenReturn(resultSet);
      when(resultSet.next()).thenReturn(true).thenReturn(false);
      when(resultSet.getString(0)).thenReturn("tvf1"); // DB returns uppercase

      SpannerIO.checkTvfExistence(databaseClient, Arrays.asList("TVF1"));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testCheckTvfExistence_NotFound() {
      DatabaseClient databaseClient = mock(DatabaseClient.class);
      ReadOnlyTransaction transaction = mock(ReadOnlyTransaction.class);
      ResultSet resultSet = mock(ResultSet.class);

      when(databaseClient.readOnlyTransaction()).thenReturn(transaction);
      when(transaction.executeQuery(any(Statement.class))).thenReturn(resultSet);
      when(resultSet.next()).thenReturn(false);

      SpannerIO.checkTvfExistence(databaseClient, Arrays.asList("missing_tvf"));
    }
  }

  /** Tests for error handling and exceptions. */
  @RunWith(JUnit4.class)
  public static class ErrorTests {

    @Test(expected = RuntimeException.class)
    public void testIsMutableChangeStream_PropagatesException() {
      DatabaseClient databaseClient = mock(DatabaseClient.class);
      ReadOnlyTransaction transaction = mock(ReadOnlyTransaction.class);

      // Mock the transaction creation
      when(databaseClient.readOnlyTransaction()).thenReturn(transaction);

      // Simulate a database failure when executing the query
      when(transaction.executeQuery(any(Statement.class)))
          .thenThrow(new RuntimeException("Database connection failed"));

      // The method should log the error and rethrow the exception
      SpannerIO.isMutableChangeStream(databaseClient, Dialect.GOOGLE_STANDARD_SQL, "test-stream");
    }
  }

  /** Exercises metadata configuration through expansion, before any worker is run. */
  @RunWith(JUnit4.class)
  public static class MetadataProjectTests {
    private SpannerIO.ReadChangeStream reader() {
      return SpannerIO.readChangeStream()
          .withSpannerConfig(
              SpannerConfig.create()
                  .withProjectId(TEST_PROJECT)
                  .withInstanceId(TEST_INSTANCE)
                  .withDatabaseId(TEST_DATABASE)
                  .withCredentials(new TestCredential()));
    }

    @Test
    public void testDefaultAndSameProject() {
      assertRouting(reader(), TEST_PROJECT, TEST_INSTANCE, TEST_DATABASE);
      SpannerIO.ReadChangeStream sameConfig = reader();
      sameConfig =
          sameConfig.withSpannerConfig(
              sameConfig
                  .getSpannerConfig()
                  .withCommitDeadline(Duration.standardSeconds(60))
                  .withRetryableCodes(ImmutableSet.of(Code.UNAVAILABLE)));
      SpannerConfig sharedMetadata =
          assertRouting(sameConfig, TEST_PROJECT, TEST_INSTANCE, TEST_DATABASE);
      assertEquals(sameConfig.buildChangeStreamSpannerConfig(), sharedMetadata);
      assertRouting(
          reader().withMetadataDatabase(TEST_METADATA_DATABASE),
          TEST_PROJECT,
          TEST_INSTANCE,
          TEST_METADATA_DATABASE);
      assertRouting(
          reader()
              .withMetadataProjectId(TEST_PROJECT)
              .withMetadataInstance(TEST_INSTANCE)
              .withMetadataDatabase(TEST_DATABASE),
          TEST_PROJECT,
          TEST_INSTANCE,
          TEST_DATABASE);
    }

    @Test
    public void testCrossProjectAndSetterOrdering() {
      SpannerIO.ReadChangeStream original = reader();
      SpannerIO.ReadChangeStream metadataFirst =
          original
              .withMetadataProjectId("metadata-project")
              .withMetadataInstance(TEST_INSTANCE)
              .withMetadataDatabase(TEST_DATABASE)
              .withProjectId("source-project");
      SpannerIO.ReadChangeStream sourceFirst =
          original
              .withProjectId("source-project")
              .withMetadataProjectId("metadata-project")
              .withMetadataInstance(TEST_INSTANCE)
              .withMetadataDatabase(TEST_DATABASE);
      assertEquals(metadataFirst.getSpannerConfig(), sourceFirst.getSpannerConfig());
      assertEquals(TEST_PROJECT, original.getSpannerConfig().getProjectId().get());
      assertNull(original.getMetadataProjectId());
      assertRouting(metadataFirst, "metadata-project", TEST_INSTANCE, TEST_DATABASE);
      assertRouting(sourceFirst, "metadata-project", TEST_INSTANCE, TEST_DATABASE);
    }

    @Test
    public void testMetadataIdsPolicyAndSerialization() {
      RetrySettings retry =
          RetrySettings.newBuilder()
              .setTotalTimeout(org.threeten.bp.Duration.ofMinutes(10))
              .build();
      SpannerIO.ReadChangeStream original = reader();
      SpannerConfig source =
          original
              .getSpannerConfig()
              .withDatabaseRole(StaticValueProvider.of("source-role"))
              .withCommitDeadline(Duration.standardSeconds(123))
              .withCommitRetrySettings(retry)
              .withExecuteStreamingSqlRetrySettings(retry)
              .withRetryableCodes(ImmutableSet.of(Code.UNAVAILABLE));
      SpannerIO.ReadChangeStream configured =
          original
              .withSpannerConfig(source)
              .withMetadataProjectId("metadata-project")
              .withMetadataInstance(TEST_METADATA_INSTANCE)
              .withMetadataDatabase(TEST_METADATA_DATABASE);
      SpannerIO.ReadChangeStream copy = SerializableUtils.clone(configured);
      assertEquals("metadata-project", copy.getMetadataProjectId());
      // PTransform intentionally does not restore superclass state during serialization.
      // Restore application-only hints through its public API to exercise the cloned configuration.
      copy.setResourceHints(configured.getResourceHints());
      SpannerConfig metadata =
          assertRouting(copy, "metadata-project", TEST_METADATA_INSTANCE, TEST_METADATA_DATABASE);
      assertEquals(copy.getSpannerConfig().getCredentials().get(), metadata.getCredentials().get());
      assertEquals(retry, metadata.getCommitRetrySettings());
      assertEquals(retry, metadata.getExecuteStreamingSqlRetrySettings());
      assertEquals(source.getRetryableCodes(), metadata.getRetryableCodes());
      assertEquals(Duration.standardSeconds(60), metadata.getCommitDeadline().get());
      assertNull(metadata.getDatabaseRole());
      assertEquals("source-role", source.getDatabaseRole().get());
      assertEquals(Duration.standardSeconds(123), source.getCommitDeadline().get());
    }

    @Test
    public void testClearProject() {
      assertRouting(
          reader().withMetadataProjectId("metadata-project").withMetadataProjectId(null),
          TEST_PROJECT,
          TEST_INSTANCE,
          TEST_DATABASE);
    }

    @Test
    public void testMetadataInstanceStillRequiresDatabase() {
      for (SpannerIO.ReadChangeStream base :
          Arrays.asList(
              reader(),
              reader().withMetadataProjectId("metadata-project").withMetadataProjectId(null))) {
        IllegalArgumentException error =
            assertThrows(
                IllegalArgumentException.class,
                () -> Pipeline.create().apply(base.withMetadataInstance(TEST_METADATA_INSTANCE)));
        assertEquals(
            "SpannerIO.readChangeStream() requires the metadata database to be set if metadata instance is set.",
            error.getMessage());
      }
    }

    @Test
    public void testMetadataProjectRequiresInstanceAndDatabase() {
      try (MockedStatic<SpannerAccessor> accessors = mockStatic(SpannerAccessor.class)) {
        accessors
            .when(() -> SpannerAccessor.getOrCreate(any(SpannerConfig.class), any()))
            .thenThrow(new AssertionError("Metadata validation must precede client construction"));
        for (String project : Arrays.asList("metadata-project", TEST_PROJECT)) {
          SpannerIO.ReadChangeStream base = reader().withMetadataProjectId(project);
          for (SpannerIO.ReadChangeStream incomplete :
              Arrays.asList(
                  base,
                  base.withMetadataInstance(TEST_METADATA_INSTANCE),
                  base.withMetadataDatabase(TEST_METADATA_DATABASE))) {
            IllegalArgumentException error =
                assertThrows(
                    IllegalArgumentException.class, () -> Pipeline.create().apply(incomplete));
            assertEquals(
                "SpannerIO.readChangeStream() requires the metadata instance and database to be set if metadata project ID is set.",
                error.getMessage());
          }
        }
      }
    }

    @Test
    public void testDaoFactoryRoutesMetadataSeparately() {
      SpannerIO.ReadChangeStream reader =
          reader()
              .withMetadataProjectId("metadata-project")
              .withMetadataInstance(TEST_INSTANCE)
              .withMetadataDatabase(TEST_DATABASE);
      SpannerConfig metadata =
          assertRouting(reader, "metadata-project", TEST_INSTANCE, TEST_DATABASE);
      SpannerConfig source = reader.buildChangeStreamSpannerConfig();
      SpannerAccessor sourceAccessor = mock(SpannerAccessor.class);
      SpannerAccessor metadataAccessor = mock(SpannerAccessor.class);
      when(sourceAccessor.getDatabaseClient()).thenReturn(mock(DatabaseClient.class));
      when(metadataAccessor.getDatabaseClient()).thenReturn(mock(DatabaseClient.class));
      when(metadataAccessor.getDatabaseAdminClient()).thenReturn(mock(DatabaseAdminClient.class));
      DaoFactory factory =
          new DaoFactory(
              source,
              TEST_CHANGE_STREAM,
              null,
              metadata,
              PartitionMetadataTableNames.fromExistingTable(TEST_DATABASE, TEST_METADATA_TABLE),
              RpcPriority.HIGH,
              "job",
              Dialect.GOOGLE_STANDARD_SQL,
              Dialect.POSTGRESQL,
              false);
      factory = SerializableUtils.clone(factory);
      try (MockedStatic<SpannerAccessor> accessors = mockStatic(SpannerAccessor.class)) {
        accessors
            .when(
                () ->
                    SpannerAccessor.getOrCreate(
                        argThat(config -> TEST_PROJECT.equals(config.getProjectId().get())), any()))
            .thenReturn(sourceAccessor);
        accessors
            .when(
                () ->
                    SpannerAccessor.getOrCreate(
                        argThat(config -> "metadata-project".equals(config.getProjectId().get())),
                        any()))
            .thenReturn(metadataAccessor);
        assertNotNull(factory.getChangeStreamDao());
        assertNotNull(factory.getPartitionMetadataDao());
        assertNotNull(factory.getPartitionMetadataAdminDao());
        accessors.verify(
            () ->
                SpannerAccessor.getOrCreate(
                    argThat(config -> "metadata-project".equals(config.getProjectId().get())),
                    any()),
            atLeastOnce());
        accessors.verify(
            () ->
                SpannerAccessor.getOrCreate(
                    argThat(config -> TEST_PROJECT.equals(config.getProjectId().get())), any()));
        verify(metadataAccessor).getDatabaseAdminClient();
      }
    }

    private SpannerConfig assertRouting(
        SpannerIO.ReadChangeStream reader, String project, String instance, String database) {
      SpannerAccessor sourceAccessor = mock(SpannerAccessor.class);
      SpannerAccessor metadataAccessor = mock(SpannerAccessor.class);
      DatabaseClient sourceClient = mock(DatabaseClient.class);
      DatabaseClient metadataClient = mock(DatabaseClient.class);
      when(sourceAccessor.getDatabaseClient()).thenReturn(sourceClient);
      when(metadataAccessor.getDatabaseClient()).thenReturn(metadataClient);
      when(sourceClient.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
      when(metadataClient.getDialect()).thenReturn(Dialect.POSTGRESQL);
      ReadOnlyTransaction tx = mock(ReadOnlyTransaction.class);
      ResultSet result = mock(ResultSet.class);
      when(sourceClient.readOnlyTransaction()).thenReturn(tx);
      when(tx.executeQuery(any(Statement.class))).thenReturn(result);
      AtomicReference<List<?>> arguments = new AtomicReference<>();
      try (MockedStatic<SpannerAccessor> accessors = mockStatic(SpannerAccessor.class);
          MockedConstruction<DaoFactory> factories =
              mockConstruction(
                  DaoFactory.class, (mock, context) -> arguments.set(context.arguments()))) {
        SpannerConfig expectedSource = reader.buildChangeStreamSpannerConfig();
        SpannerConfig expectedMetadata =
            MetadataSpannerConfigFactory.create(expectedSource, instance, database)
                .withProjectId(project);
        boolean sharedConfig = expectedSource.equals(expectedMetadata);
        accessors
            .when(() -> SpannerAccessor.getOrCreate(any(SpannerConfig.class), any()))
            .thenAnswer(
                invocation -> {
                  SpannerConfig config = invocation.getArgument(0);
                  if (config.equals(expectedSource)) {
                    return sourceAccessor;
                  }
                  if (config.equals(expectedMetadata)) {
                    return metadataAccessor;
                  }
                  throw new AssertionError("Unexpected Spanner configuration: " + config);
                });
        Pipeline.create().apply(reader);
        assertEquals(1, factories.constructed().size());
        List<?> args = arguments.get();
        SpannerConfig source = (SpannerConfig) args.get(0);
        SpannerConfig metadata = (SpannerConfig) args.get(3);
        assertEquals(reader.getSpannerConfig().getProjectId().get(), source.getProjectId().get());
        assertEquals(project, metadata.getProjectId().get());
        assertEquals(instance, metadata.getInstanceId().get());
        assertEquals(database, metadata.getDatabaseId().get());
        assertEquals(Dialect.GOOGLE_STANDARD_SQL, args.get(7));
        assertEquals(sharedConfig ? Dialect.GOOGLE_STANDARD_SQL : Dialect.POSTGRESQL, args.get(8));
        // This exact effective config was used for dialect detection before DaoFactory existed.
        accessors.verify(
            () -> SpannerAccessor.getOrCreate(eq(expectedSource), any()), atLeastOnce());
        accessors.verify(
            () -> SpannerAccessor.getOrCreate(eq(expectedMetadata), any()), atLeastOnce());
        verify(sourceClient, atLeastOnce()).getDialect();
        if (!sharedConfig) {
          verify(metadataClient).getDialect();
        }
        return metadata;
      }
    }
  }

  /** Tests start time validation during pipeline expansion. */
  @RunWith(JUnit4.class)
  public static class StartTimeValidationTests {
    private SpannerIO.ReadChangeStream reader() {
      return SpannerIO.readChangeStream()
          .withSpannerConfig(
              SpannerConfig.create()
                  .withProjectId(TEST_PROJECT)
                  .withInstanceId(TEST_INSTANCE)
                  .withDatabaseId(TEST_DATABASE)
                  .withCredentials(new TestCredential()));
    }

    @Test
    public void testFutureStartTimeIsRejected() {
      assertStartTimeRejected(reader(), Duration.standardMinutes(3));
      assertStartTimeRejected(reader(), Duration.standardDays(365));
      assertStartTimeRejected(reader().withLowLatency(), Duration.standardMinutes(3));
    }

    @Test
    public void testBoundedFutureStartTimeIsRejected() {
      Timestamp startAt = fromNow(Duration.standardMinutes(5));
      Timestamp endAt = fromNow(Duration.standardMinutes(10));
      assertStartTimeRejected(
          reader().withInclusiveStartAt(startAt).withInclusiveEndAt(endAt), startAt);
    }

    @Test
    public void testStartTimeAfterEndTimeStillThrowsBeforeFutureCheck() {
      Timestamp startAt = fromNow(Duration.standardMinutes(10));
      Timestamp endAt = fromNow(Duration.standardMinutes(5));
      try (MockedStatic<SpannerAccessor> accessors = mockStatic(SpannerAccessor.class)) {
        accessors
            .when(() -> SpannerAccessor.getOrCreate(any(SpannerConfig.class), any()))
            .thenThrow(
                new AssertionError("Start time validation must precede client construction"));
        IllegalArgumentException error =
            assertThrows(
                IllegalArgumentException.class,
                () ->
                    Pipeline.create()
                        .apply(reader().withInclusiveStartAt(startAt).withInclusiveEndAt(endAt)));
        assertEquals("Start time cannot be after end time.", error.getMessage());
      }
    }

    @Test
    public void testPastNowAndSlightlyAheadStartTimesAreAccepted() {
      assertExpanded(reader().withInclusiveStartAt(fromNow(Duration.standardMinutes(-5))));
      assertExpanded(reader().withInclusiveStartAt(Timestamp.now()));
      assertExpanded(reader().withInclusiveStartAt(fromNow(Duration.standardSeconds(30))));
      assertExpanded(reader().withLowLatency().withInclusiveStartAt(Timestamp.now()));
      // Keep the default 2-minute clock-skew allowance even when low latency mode is enabled.
      assertExpanded(
          reader().withLowLatency().withInclusiveStartAt(fromNow(Duration.standardSeconds(30))));
    }

    private void assertStartTimeRejected(SpannerIO.ReadChangeStream reader, Duration ahead) {
      Timestamp startAt = fromNow(ahead);
      assertStartTimeRejected(reader.withInclusiveStartAt(startAt), startAt);
    }

    private void assertStartTimeRejected(SpannerIO.ReadChangeStream reader, Timestamp startAt) {
      try (MockedStatic<SpannerAccessor> accessors = mockStatic(SpannerAccessor.class)) {
        accessors
            .when(() -> SpannerAccessor.getOrCreate(any(SpannerConfig.class), any()))
            .thenThrow(
                new AssertionError("Start time validation must precede client construction"));
        Timestamp minExpectedLatest =
            fromNow(DEFAULT_REAL_TIME_CHECKPOINT_INTERVAL.minus(Duration.standardSeconds(5)));
        IllegalArgumentException error =
            assertThrows(IllegalArgumentException.class, () -> Pipeline.create().apply(reader));
        Timestamp maxExpectedLatest =
            fromNow(DEFAULT_REAL_TIME_CHECKPOINT_INTERVAL.plus(Duration.standardSeconds(5)));
        String expectedPrefix =
            "SpannerIO.readChangeStream() requires the start time to not be in the future, but got: "
                + startAt
                + " (latest allowed: ";
        String message = error.getMessage();
        assertNotNull(message);
        assertTrue(
            "Unexpected error message: " + message,
            message.startsWith(expectedPrefix) && message.endsWith(")."));
        Timestamp reportedLatest =
            Timestamp.parseTimestamp(
                message.substring(expectedPrefix.length(), message.length() - 2));
        assertTrue(reportedLatest.compareTo(minExpectedLatest) >= 0);
        assertTrue(reportedLatest.compareTo(maxExpectedLatest) <= 0);
      }
    }

    private void assertExpanded(SpannerIO.ReadChangeStream reader) {
      SpannerAccessor accessor = mock(SpannerAccessor.class);
      DatabaseClient client = mock(DatabaseClient.class);
      ReadOnlyTransaction tx = mock(ReadOnlyTransaction.class);
      ResultSet result = mock(ResultSet.class);
      when(accessor.getDatabaseClient()).thenReturn(client);
      when(client.getDialect()).thenReturn(Dialect.GOOGLE_STANDARD_SQL);
      when(client.readOnlyTransaction()).thenReturn(tx);
      when(tx.executeQuery(any(Statement.class))).thenReturn(result);
      try (MockedStatic<SpannerAccessor> accessors = mockStatic(SpannerAccessor.class);
          MockedConstruction<DaoFactory> factories = mockConstruction(DaoFactory.class)) {
        accessors
            .when(() -> SpannerAccessor.getOrCreate(any(SpannerConfig.class), any()))
            .thenReturn(accessor);
        Pipeline.create().apply(reader);
        assertEquals(1, factories.constructed().size());
      }
    }

    private Timestamp fromNow(Duration offset) {
      return Timestamp.ofTimeMicroseconds(Instant.now().plus(offset).getMillis() * 1000L);
    }
  }
}
