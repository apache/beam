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
package org.apache.beam.sdk.io.jdbc;

import static org.apache.beam.sdk.io.jdbc.JdbcUtil.JDBC_DRIVER_MAP;
import static org.apache.beam.sdk.io.jdbc.JdbcUtil.registerJdbcDriver;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;

import com.google.auto.service.AutoService;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.ServiceLoader;
import javax.sql.DataSource;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.common.DatabaseTestHelper;
import org.apache.beam.sdk.io.common.TestRow;
import org.apache.beam.sdk.io.jdbc.providers.ReadFromOracleSchemaTransformProvider;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableMap;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class JdbcReadSchemaTransformProviderTest {

  @AutoService(SchemaTransformProvider.class)
  public static class ReadFromDerbySchemaTransformProvider extends JdbcReadSchemaTransformProvider {

    @Override
    public String identifier() {
      return "beam:schematransform:org.apache.beam:derby_read:v1";
    }

    @Override
    public String description() {
      return inheritedDescription("Derby", "ReadFromDerby", "derby", 5432);
    }

    @Override
    protected String jdbcType() {
      return "derby";
    }
  }

  private static final JdbcIO.DataSourceConfiguration DATA_SOURCE_CONFIGURATION =
      JdbcIO.DataSourceConfiguration.create(
          "org.apache.derby.jdbc.EmbeddedDriver", "jdbc:derby:memory:testDB;create=true");
  private static final int EXPECTED_ROW_COUNT = 1000;

  private static final DataSource DATA_SOURCE = DATA_SOURCE_CONFIGURATION.buildDatasource();
  private static final String READ_TABLE_NAME = DatabaseTestHelper.getTestTableName("UT_READ");

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @BeforeClass
  public static void beforeClass() throws Exception {
    // by default, derby uses a lock timeout of 60 seconds. In order to speed up the test
    // and detect the lock faster, we decrease this timeout
    System.setProperty("derby.locks.waitTimeout", "2");
    System.setProperty("derby.stream.error.file", "build/derby.log");

    registerJdbcDriver(
        ImmutableMap.of(
            "derby", Objects.requireNonNull(DATA_SOURCE_CONFIGURATION.getDriverClassName()).get()));

    DatabaseTestHelper.createTable(DATA_SOURCE, READ_TABLE_NAME);
    addInitialData(DATA_SOURCE, READ_TABLE_NAME);
  }

  @Test
  public void testInvalidReadSchemaOptions() {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
              .setDriverClassName("")
              .setJdbcUrl("")
              .build()
              .validate();
        });
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
              .setDriverClassName("ClassName")
              .setJdbcUrl("JdbcUrl")
              .setLocation("Location")
              .setReadQuery("Query")
              .build()
              .validate();
        });
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
              .setDriverClassName("ClassName")
              .setJdbcUrl("JdbcUrl")
              .build()
              .validate();
        });
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
              .setJdbcUrl("JdbcUrl")
              .setLocation("Location")
              .setJdbcType("invalidType")
              .build()
              .validate();
        });
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
              .setJdbcUrl("JdbcUrl")
              .setLocation("Location")
              .build()
              .validate();
        });
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
              .setDriverClassName("ClassName")
              .setJdbcUrl("JdbcUrl")
              .setReadQuery("Query")
              .setPartitionColumn("Id")
              .build()
              .validate();
        });
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
              .setDriverClassName("ClassName")
              .setJdbcUrl("JdbcUrl")
              .setLocation("Location")
              .setFetchSize(-1)
              .build()
              .validate();
        });
    for (String nonMySqlType : new String[] {"postgres", "mssql", "oracle"}) {
      assertThrows(
          IllegalArgumentException.class,
          () -> {
            JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
                .setJdbcUrl("JdbcUrl")
                .setLocation("Location")
                .setJdbcType(nonMySqlType)
                .setFetchSize(Integer.MIN_VALUE)
                .build()
                .validate();
          });
      assertThrows(
          IllegalArgumentException.class,
          () -> {
            JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
                .setJdbcUrl("JdbcUrl")
                .setLocation("Location")
                .setJdbcType(nonMySqlType)
                .setFetchSize(-1)
                .build()
                .validate();
          });
    }
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          new ReadFromOracleSchemaTransformProvider()
              .from(
                  JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
                      .setJdbcUrl("jdbc:oracle:thin:@host:1521/db")
                      .setLocation("Location")
                      .setFetchSize(Integer.MIN_VALUE)
                      .build());
        });
  }

  @Test
  public void testValidReadSchemaOptions() {
    for (String jdbcType : JDBC_DRIVER_MAP.keySet()) {
      JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
          .setJdbcUrl("JdbcUrl")
          .setLocation("Location")
          .setJdbcType(jdbcType)
          .build()
          .validate();
    }
    JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
        .setJdbcUrl("JdbcUrl")
        .setLocation("Location")
        .setJdbcType("mysql")
        .setFetchSize(Integer.MIN_VALUE)
        .build()
        .validate();
  }

  @Test
  public void testRead() {
    JdbcReadSchemaTransformProvider provider = null;
    for (SchemaTransformProvider p : ServiceLoader.load(SchemaTransformProvider.class)) {
      if (p instanceof JdbcReadSchemaTransformProvider) {
        provider = (JdbcReadSchemaTransformProvider) p;
        break;
      }
    }
    assertNotNull(provider);

    PCollection<Row> output =
        PCollectionRowTuple.empty(pipeline)
            .apply(
                provider.from(
                    JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
                        .setDriverClassName(DATA_SOURCE_CONFIGURATION.getDriverClassName().get())
                        .setJdbcUrl(DATA_SOURCE_CONFIGURATION.getUrl().get())
                        .setLocation(READ_TABLE_NAME)
                        .build()))
            .get("output");
    Long expected = Long.valueOf(EXPECTED_ROW_COUNT);
    PAssert.that(output.apply(Count.globally())).containsInAnyOrder(expected);
    pipeline.run();
  }

  @Test
  public void testReadWithJdbcTypeSpecified() {
    JdbcReadSchemaTransformProvider provider = null;
    for (SchemaTransformProvider p : ServiceLoader.load(SchemaTransformProvider.class)) {
      if (p instanceof JdbcReadSchemaTransformProvider) {
        provider = (JdbcReadSchemaTransformProvider) p;
        break;
      }
    }
    assertNotNull(provider);

    PCollection<Row> output =
        PCollectionRowTuple.empty(pipeline)
            .apply(
                provider.from(
                    JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
                        .setJdbcUrl(DATA_SOURCE_CONFIGURATION.getUrl().get())
                        .setJdbcType("derby")
                        .setLocation(READ_TABLE_NAME)
                        .build()))
            .get("output");
    Long expected = Long.valueOf(EXPECTED_ROW_COUNT);
    PAssert.that(output.apply(Count.globally())).containsInAnyOrder(expected);
    pipeline.run();
  }

  @Test
  public void testReadWithJdbcDerbyTransformTypeSpecified() {
    JdbcReadSchemaTransformProvider provider = null;
    for (SchemaTransformProvider p : ServiceLoader.load(SchemaTransformProvider.class)) {
      if (p instanceof ReadFromDerbySchemaTransformProvider) {
        provider = (JdbcReadSchemaTransformProvider) p;
        break;
      }
    }
    assertNotNull(provider);

    PCollection<Row> output =
        PCollectionRowTuple.empty(pipeline)
            .apply(
                provider.from(
                    ReadFromDerbySchemaTransformProvider.JdbcReadSchemaTransformConfiguration
                        .builder()
                        .setJdbcUrl(DATA_SOURCE_CONFIGURATION.getUrl().get())
                        .setLocation(READ_TABLE_NAME)
                        .build()))
            .get("output");
    Long expected = Long.valueOf(EXPECTED_ROW_COUNT);
    PAssert.that(output.apply(Count.globally())).containsInAnyOrder(expected);
    pipeline.run();
  }

  @Test
  public void testReadWithPartitions() {
    JdbcReadSchemaTransformProvider provider = null;
    for (SchemaTransformProvider p : ServiceLoader.load(SchemaTransformProvider.class)) {
      if (p instanceof JdbcReadSchemaTransformProvider) {
        provider = (JdbcReadSchemaTransformProvider) p;
        break;
      }
    }
    assertNotNull(provider);

    PCollection<Row> output =
        PCollectionRowTuple.empty(pipeline)
            .apply(
                provider.from(
                    JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
                        .setDriverClassName(DATA_SOURCE_CONFIGURATION.getDriverClassName().get())
                        .setJdbcUrl(DATA_SOURCE_CONFIGURATION.getUrl().get())
                        .setLocation(READ_TABLE_NAME)
                        .setPartitionColumn("Id")
                        .setNumPartitions(6)
                        .build()))
            .get("output");
    Long expected = Long.valueOf(EXPECTED_ROW_COUNT);
    PAssert.that(output.apply(Count.globally())).containsInAnyOrder(expected);
    pipeline.run();
  }

  @Test
  public void testReadWithPartitionsWithJdbcTypeSpecified() {
    JdbcReadSchemaTransformProvider provider = null;
    for (SchemaTransformProvider p : ServiceLoader.load(SchemaTransformProvider.class)) {
      if (p instanceof JdbcReadSchemaTransformProvider) {
        provider = (JdbcReadSchemaTransformProvider) p;
        break;
      }
    }
    assertNotNull(provider);

    PCollection<Row> output =
        PCollectionRowTuple.empty(pipeline)
            .apply(
                provider.from(
                    JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
                        .setJdbcUrl(DATA_SOURCE_CONFIGURATION.getUrl().get())
                        .setJdbcType("derby")
                        .setLocation(READ_TABLE_NAME)
                        .setPartitionColumn("Id")
                        .setNumPartitions(6)
                        .build()))
            .get("output");
    Long expected = Long.valueOf(EXPECTED_ROW_COUNT);
    PAssert.that(output.apply(Count.globally())).containsInAnyOrder(expected);
    pipeline.run();
  }

  @Test
  public void testMySqlStreamingFetchSizeReachesRead() {
    applyReadWithFetchSize(Integer.MIN_VALUE, null);
    assertEquals(Collections.singletonList(Integer.MIN_VALUE), appliedFetchSizes());
  }

  @Test
  public void testMySqlStreamingFetchSizeReachesReadWithPartitions() {
    applyReadWithFetchSize(Integer.MIN_VALUE, "Id");
    assertEquals(Collections.singletonList(Integer.MIN_VALUE), appliedFetchSizes());
  }

  @Test
  public void testZeroFetchSizeKeepsDefault() {
    applyReadWithFetchSize(0, null);
    assertEquals(Collections.singletonList(JdbcIO.readRows().getFetchSize()), appliedFetchSizes());
  }

  /** Applies the read without running it, so the test only checks how it was configured. */
  private void applyReadWithFetchSize(int fetchSize, @Nullable String partitionColumn) {
    pipeline.enableAbandonedNodeEnforcement(false);
    JdbcReadSchemaTransformProvider provider = null;
    for (SchemaTransformProvider p : ServiceLoader.load(SchemaTransformProvider.class)) {
      if (p.getClass().equals(JdbcReadSchemaTransformProvider.class)) {
        provider = (JdbcReadSchemaTransformProvider) p;
        break;
      }
    }
    assertNotNull(provider);
    PCollectionRowTuple.empty(pipeline)
        .apply(
            provider.from(
                JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration.builder()
                    .setDriverClassName(DATA_SOURCE_CONFIGURATION.getDriverClassName().get())
                    .setJdbcUrl(DATA_SOURCE_CONFIGURATION.getUrl().get())
                    .setLocation(READ_TABLE_NAME)
                    .setPartitionColumn(partitionColumn)
                    .setFetchSize(fetchSize)
                    .build()));
  }

  private List<Integer> appliedFetchSizes() {
    List<Integer> fetchSizes = new ArrayList<>();
    pipeline.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public CompositeBehavior enterCompositeTransform(TransformHierarchy.Node node) {
            PTransform<?, ?> transform = node.getTransform();
            if (transform instanceof JdbcIO.ReadRows) {
              fetchSizes.add(((JdbcIO.ReadRows) transform).getFetchSize());
            } else if (transform instanceof JdbcIO.ReadWithPartitions) {
              fetchSizes.add(((JdbcIO.ReadWithPartitions<?, ?>) transform).getFetchSize());
            }
            return CompositeBehavior.ENTER_TRANSFORM;
          }
        });
    return fetchSizes;
  }

  /** Create test data that is consistent with that generated by TestRow. */
  private static void addInitialData(DataSource dataSource, String tableName) throws SQLException {
    try (Connection connection = dataSource.getConnection()) {
      connection.setAutoCommit(false);
      try (PreparedStatement preparedStatement =
          connection.prepareStatement(String.format("insert into %s values (?,?)", tableName))) {
        for (int i = 0; i < EXPECTED_ROW_COUNT; i++) {
          preparedStatement.clearParameters();
          preparedStatement.setInt(1, i);
          preparedStatement.setString(2, TestRow.getNameForSeed(i));
          preparedStatement.executeUpdate();
        }
      }
      connection.commit();
    }
  }
}
