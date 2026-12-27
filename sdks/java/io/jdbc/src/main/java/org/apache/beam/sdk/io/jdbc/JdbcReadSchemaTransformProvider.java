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
import static org.apache.beam.sdk.io.jdbc.JdbcUtil.MYSQL;

import com.google.auto.service.AutoService;
import com.google.auto.value.AutoValue;
import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.NoSuchSchemaException;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaFieldDescription;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.schemas.transforms.TypedSchemaTransformProvider;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Strings;
import org.checkerframework.checker.initialization.qual.Initialized;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.UnknownKeyFor;

/**
 * An implementation of {@link org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider} for
 * reading from JDBC connections using {@link org.apache.beam.sdk.io.jdbc.JdbcIO}.
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
@AutoService(SchemaTransformProvider.class)
public class JdbcReadSchemaTransformProvider
    extends TypedSchemaTransformProvider<
        JdbcReadSchemaTransformProvider.JdbcReadSchemaTransformConfiguration> {

  @Override
  public @UnknownKeyFor @NonNull @Initialized String identifier() {
    return "beam:schematransform:org.apache.beam:jdbc_read:v1";
  }

  @Override
  public String description() {
    return "Read from a JDBC source using a SQL query or by directly accessing a single table.\n"
        + "\n"
        + "This transform can be used to read from a JDBC source using either a given JDBC driver jar "
        + "and class name, or by using one of the default packaged drivers given a `jdbc_type`.\n"
        + "\n"
        + "#### Using a default driver\n"
        + "\n"
        + "This transform comes packaged with drivers for several popular JDBC distributions. The following "
        + "distributions can be declared as the `jdbc_type`: "
        + JDBC_DRIVER_MAP.keySet().toString().replaceAll("[\\[\\]]", "")
        + ".\n"
        + "\n"
        + "For example, reading a MySQL source using a SQL query: ::"
        + "\n"
        + "    - type: ReadFromJdbc\n"
        + "      config:\n"
        + "        jdbc_type: mysql\n"
        + "        url: \"jdbc:mysql://my-host:3306/database\"\n"
        + "        query: \"SELECT * FROM table\"\n"
        + "\n"
        + "\n"
        + "**Note**: See the following transforms which are built on top of this transform and simplify "
        + "this logic for several popular JDBC distributions:\n\n"
        + " - ReadFromMySql\n"
        + " - ReadFromPostgres\n"
        + " - ReadFromOracle\n"
        + " - ReadFromSqlServer\n"
        + "\n"
        + "#### Declaring custom JDBC drivers\n"
        + "\n"
        + "If reading from a JDBC source not listed above, or if it is necessary to use a custom driver not "
        + "packaged with Beam, one must define a JDBC driver and class name.\n"
        + "\n"
        + "For example, reading a MySQL source table: ::"
        + "\n"
        + "    - type: ReadFromJdbc\n"
        + "      config:\n"
        + "        driver_jars: \"path/to/some/jdbc.jar\"\n"
        + "        driver_class_name: \"com.mysql.jdbc.Driver\"\n"
        + "        url: \"jdbc:mysql://my-host:3306/database\"\n"
        + "        table: \"my-table\"\n"
        + "\n"
        + "#### Connection Properties\n"
        + "\n"
        + "Connection properties are properties sent to the Driver used to connect to the JDBC source. For example, "
        + "to set the character encoding to UTF-8, one could write: ::\n"
        + "\n"
        + "    - type: ReadFromJdbc\n"
        + "      config:\n"
        + "        connectionProperties: \"characterEncoding=UTF-8;\"\n"
        + "        ...\n"
        + "All properties should be semi-colon-delimited (e.g. \"key1=value1;key2=value2;\")\n"
        + "\n"
        + "#### Using Secret Manager\n"
        + "\n"
        + "Secret Manager is supported to avoid storing sensitive credentials such as database passwords "
        + "in plain text. You can configure `secret_manager` (e.g. `GoogleCloudSecretManager`) and provide the "
        + "secret specification string in JSON format to `password`.\n"
        + "\n"
        + "For example, for Google Cloud Secret Manager: ::\n"
        + "\n"
        + "    - type: ReadFromJdbc\n"
        + "      config:\n"
        + "        jdbc_type: mysql\n"
        + "        url: \"jdbc:mysql://my-host:3306/database\"\n"
        + "        username: \"my-username\"\n"
        + "        password: \"{\\\"name\\\": \\\"my-db-secret\\\", \\\"project\\\": \\\"my-project\\\"}\"\n"
        + "        secret_manager: \"GoogleCloudSecretManager\"\n"
        + "        query: \"SELECT * FROM table\"\n";
  }

  protected String inheritedDescription(
      String prettyName, String transformName, String databaseSchema, int defaultJdbcPort) {
    return String.format(
        "Read from a %s source using a SQL query or by directly accessing a single table.%n"
            + "%n"
            + "This is a special case of ReadFromJdbc that includes the "
            + "necessary %s Driver and classes.%n"
            + "%n"
            + "An example of using %s with SQL query: ::%n"
            + "%n"
            + "    - type: %s%n"
            + "      config:%n"
            + "        url: \"jdbc:%s://my-host:%d/database\"%n"
            + "        query: \"SELECT * FROM table\"%n"
            + "%n"
            + "It is also possible to read a table by specifying a table name. For example, the "
            + "following configuration will perform a read on an entire table: ::%n"
            + "%n"
            + "    - type: %s%n"
            + "      config:%n"
            + "        url: \"jdbc:%s://my-host:%d/database\"%n"
            + "        table: \"my-table\"%n",
        prettyName,
        prettyName,
        transformName,
        transformName,
        databaseSchema,
        defaultJdbcPort,
        transformName,
        databaseSchema,
        defaultJdbcPort);
  }

  @Override
  protected @UnknownKeyFor @NonNull @Initialized Class<JdbcReadSchemaTransformConfiguration>
      configurationClass() {
    return JdbcReadSchemaTransformConfiguration.class;
  }

  protected String jdbcType() {
    return "";
  }

  @Override
  protected @UnknownKeyFor @NonNull @Initialized SchemaTransform from(
      JdbcReadSchemaTransformConfiguration configuration) {
    configuration.validate(jdbcType());
    return new JdbcReadSchemaTransform(configuration, jdbcType());
  }

  protected static class JdbcReadSchemaTransform extends SchemaTransform implements Serializable {

    JdbcReadSchemaTransformConfiguration config;
    private final String jdbcType;

    public JdbcReadSchemaTransform(JdbcReadSchemaTransformConfiguration config, String jdbcType) {
      this.config = config;
      this.jdbcType = jdbcType;
    }

    protected JdbcIO.DataSourceConfiguration dataSourceConfiguration() {
      String driverClassName = config.getDriverClassName();

      if (Strings.isNullOrEmpty(driverClassName)) {
        driverClassName =
            JDBC_DRIVER_MAP.get(
                Objects.requireNonNull(
                        !Strings.isNullOrEmpty(jdbcType) ? jdbcType : config.getJdbcType())
                    .toLowerCase());
      }

      JdbcIO.DataSourceConfiguration dsConfig =
          JdbcIO.DataSourceConfiguration.create(driverClassName, config.getJdbcUrl())
              .withUsername("".equals(config.getUsername()) ? null : config.getUsername())
              .withPassword("".equals(config.getPassword()) ? null : config.getPassword());
      String connectionProperties = config.getConnectionProperties();
      if (connectionProperties != null) {
        dsConfig = dsConfig.withConnectionProperties(connectionProperties);
      }

      String secretManager = config.getSecretManager();
      if (secretManager != null) {
        dsConfig = dsConfig.withSecretManager(secretManager);
      }

      List<@org.checkerframework.checker.nullness.qual.Nullable String> initialSql =
          config.getConnectionInitSql();
      if (initialSql != null && initialSql.size() > 0) {
        dsConfig = dsConfig.withConnectionInitSqls(initialSql);
      }

      String driverJars = config.getDriverJars();
      if (driverJars != null) {
        dsConfig = dsConfig.withDriverJars(config.getDriverJars());
      }

      return dsConfig;
    }

    @Override
    public PCollectionRowTuple expand(PCollectionRowTuple input) {
      config.validate(jdbcType);
      // If we define a partition column, we follow a different route.
      @Nullable String partitionColumn = config.getPartitionColumn();
      @Nullable String location = config.getLocation();
      if (partitionColumn != null) {
        JdbcIO.ReadWithPartitions<Row, ?> readRowsWithParitions =
            JdbcIO.<Row>readWithPartitions()
                .withDataSourceConfiguration(dataSourceConfiguration())
                .withTable(location)
                .withPartitionColumn(partitionColumn)
                .withRowOutput();

        @Nullable Integer partitions = config.getNumPartitions();
        if (partitions != null) {
          readRowsWithParitions = readRowsWithParitions.withNumPartitions(partitions);
        }

        @Nullable Integer fetchSize = config.getFetchSize();
        if (fetchSize != null && (fetchSize > 0 || fetchSize == Integer.MIN_VALUE)) {
          readRowsWithParitions = readRowsWithParitions.withFetchSize(fetchSize);
        }

        @Nullable Boolean disableAutoCommit = config.getDisableAutoCommit();
        if (disableAutoCommit != null) {
          readRowsWithParitions = readRowsWithParitions.withDisableAutoCommit(disableAutoCommit);
        }
        return PCollectionRowTuple.of("output", input.getPipeline().apply(readRowsWithParitions));
      }
      @Nullable String readQuery = config.getReadQuery();
      if (readQuery == null) {
        readQuery = String.format("SELECT * FROM %s", location);
      }
      JdbcIO.ReadRows readRows =
          JdbcIO.readRows()
              .withDataSourceConfiguration(dataSourceConfiguration())
              .withQuery(readQuery);

      @Nullable Integer fetchSize = config.getFetchSize();
      if (fetchSize != null && (fetchSize > 0 || fetchSize == Integer.MIN_VALUE)) {
        readRows = readRows.withFetchSize(fetchSize);
      }
      @Nullable Boolean outputParallelization = config.getOutputParallelization();
      if (outputParallelization != null) {
        readRows = readRows.withOutputParallelization(outputParallelization);
      }
      @Nullable Boolean disableAutoCommit = config.getDisableAutoCommit();
      if (disableAutoCommit != null) {
        readRows = readRows.withDisableAutoCommit(disableAutoCommit);
      }
      return PCollectionRowTuple.of("output", input.getPipeline().apply(readRows));
    }

    public Row getConfigurationRow() {
      try {
        // To stay consistent with our SchemaTransform configuration naming conventions,
        // we sort lexicographically
        return SchemaRegistry.createDefault()
            .getToRowFunction(JdbcReadSchemaTransformConfiguration.class)
            .apply(config)
            .sorted()
            .toSnakeCase();
      } catch (NoSuchSchemaException e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Override
  public @UnknownKeyFor @NonNull @Initialized List<@UnknownKeyFor @NonNull @Initialized String>
      inputCollectionNames() {
    return Collections.emptyList();
  }

  @Override
  public @UnknownKeyFor @NonNull @Initialized List<@UnknownKeyFor @NonNull @Initialized String>
      outputCollectionNames() {
    return Collections.singletonList("output");
  }

  @AutoValue
  @DefaultSchema(AutoValueSchema.class)
  public abstract static class JdbcReadSchemaTransformConfiguration implements Serializable {

    @SchemaFieldDescription("Connection URL for the JDBC source.")
    public abstract String getJdbcUrl();

    @SchemaFieldDescription(
        "Sets the connection init sql statements used by the Driver. Only MySQL and MariaDB support this.")
    @Nullable
    public abstract List<@org.checkerframework.checker.nullness.qual.Nullable String>
        getConnectionInitSql();

    @SchemaFieldDescription(
        "Used to set connection properties passed to the JDBC driver not already defined as standalone parameter (e.g. username and password can be set using parameters above accordingly). Format of the string must be \"key1=value1;key2=value2;\".")
    @Nullable
    public abstract String getConnectionProperties();

    @SchemaFieldDescription(
        "Whether to disable auto commit on read. Defaults to true if not provided. The need for this config varies depending on the database platform. Informix requires this to be set to false while Postgres requires this to be set to true.")
    @Nullable
    public abstract Boolean getDisableAutoCommit();

    @SchemaFieldDescription(
        "Name of a Java Driver class to use to connect to the JDBC source. For example, \"com.mysql.jdbc.Driver\".")
    @Nullable
    public abstract String getDriverClassName();

    @SchemaFieldDescription(
        "Comma separated path(s) for the JDBC driver jar(s). This can be a local path or GCS (gs://) path.")
    @Nullable
    public abstract String getDriverJars();

    @SchemaFieldDescription(
        "This method is used to override the size of the data that is going to be fetched and loaded in memory per every database call. It should ONLY be used if the default value throws memory errors. "
            + "MySQL loads the whole result into memory unless the fetch size is -2147483648 (Integer.MIN_VALUE), which streams rows one by one, "
            + "or useCursorFetch=true is set in the JDBC URL or connection properties, which fetches rows in batches of the fetch size.")
    @Nullable
    public abstract Integer getFetchSize();

    @SchemaFieldDescription(
        "Type of JDBC source. When specified, an appropriate default Driver will be packaged with the transform. One of mysql, postgres, oracle, or mssql.")
    @Nullable
    public abstract String getJdbcType();

    @SchemaFieldDescription("Name of the table to read from.")
    @Nullable
    public abstract String getLocation();

    @SchemaFieldDescription("Name of a column of numeric type that will be used for partitioning.")
    @Nullable
    public abstract String getPartitionColumn();

    @SchemaFieldDescription("The number of partitions")
    @Nullable
    public abstract Integer getNumPartitions();

    @SchemaFieldDescription(
        "Whether to reshuffle the resulting PCollection so results are distributed to all workers.")
    @Nullable
    public abstract Boolean getOutputParallelization();

    @SchemaFieldDescription(
        "Password for the JDBC source. Can be specified as a plain password, or as a secret specification in JSON format if used with a secret manager.")
    @Nullable
    public abstract String getPassword();

    @SchemaFieldDescription("SQL query used to query the JDBC source.")
    @Nullable
    public abstract String getReadQuery();

    @SchemaFieldDescription(
        "Secret Manager to use for fetching secret values. Available options: 'GoogleCloudSecretManager', 'GoogleCloudHsmGeneratedSecretManager'. If not set, no secret manager is used and the password is treated as a plain password.")
    @Nullable
    public abstract String getSecretManager();

    @SchemaFieldDescription("Username for the JDBC source.")
    @Nullable
    public abstract String getUsername();

    public void validate() {
      validate("");
    }

    public void validate(String jdbcType) throws IllegalArgumentException {
      if (Strings.isNullOrEmpty(getJdbcUrl())) {
        throw new IllegalArgumentException("JDBC URL cannot be blank");
      }

      jdbcType = !Strings.isNullOrEmpty(jdbcType) ? jdbcType : getJdbcType();

      boolean driverClassNamePresent = !Strings.isNullOrEmpty(getDriverClassName());
      boolean driverJarsPresent = !Strings.isNullOrEmpty(getDriverJars());
      boolean jdbcTypePresent = !Strings.isNullOrEmpty(jdbcType);
      if (!driverClassNamePresent && !driverJarsPresent && !jdbcTypePresent) {
        throw new IllegalArgumentException(
            "If JDBC type is not specified, then Driver Class Name and Driver Jars must be specified.");
      }
      if (!driverClassNamePresent && !jdbcTypePresent) {
        throw new IllegalArgumentException(
            "One of JDBC Driver class name or JDBC type must be specified.");
      }
      if (jdbcTypePresent
          && !JDBC_DRIVER_MAP.containsKey(Objects.requireNonNull(jdbcType).toLowerCase())) {
        throw new IllegalArgumentException("JDBC type must be one of " + JDBC_DRIVER_MAP.keySet());
      }

      boolean readQueryPresent = (getReadQuery() != null && !"".equals(getReadQuery()));
      boolean locationPresent = (getLocation() != null && !"".equals(getLocation()));
      boolean partitionColumnPresent =
          (getPartitionColumn() != null && !"".equals(getPartitionColumn()));

      // If you specify a readQuery, it is to be used instead of a table.
      if (readQueryPresent && locationPresent) {
        throw new IllegalArgumentException("Query and Table are mutually exclusive configurations");
      }
      if (!readQueryPresent && !locationPresent) {
        throw new IllegalArgumentException("Either Query or Table must be specified.");
      }
      // Reading with partitions only supports table argument.
      if (partitionColumnPresent && !locationPresent) {
        throw new IllegalArgumentException("Table must be specified to read with partitions.");
      }

      @Nullable Integer fetchSize = getFetchSize();
      if (fetchSize != null && fetchSize < 0) {
        if (jdbcTypePresent && !MYSQL.equalsIgnoreCase(jdbcType)) {
          if (fetchSize == Integer.MIN_VALUE) {
            throw new IllegalArgumentException(
                "fetchSize of Integer.MIN_VALUE (-2147483648) is only supported for MySQL");
          }
          throw new IllegalArgumentException("fetchSize must be >= 0 for " + jdbcType);
        }
        if (fetchSize != Integer.MIN_VALUE) {
          throw new IllegalArgumentException(
              "fetchSize must be >= 0 or equal to Integer.MIN_VALUE (-2147483648)");
        }
      }
    }

    public static Builder builder() {
      return new AutoValue_JdbcReadSchemaTransformProvider_JdbcReadSchemaTransformConfiguration
          .Builder();
    }

    public abstract Builder toBuilder();

    @AutoValue.Builder
    public abstract static class Builder {
      public abstract Builder setDriverClassName(String value);

      public abstract Builder setJdbcType(String value);

      public abstract Builder setJdbcUrl(String value);

      public abstract Builder setUsername(String value);

      public abstract Builder setPassword(String value);

      public abstract Builder setLocation(String value);

      public abstract Builder setPartitionColumn(String value);

      public abstract Builder setNumPartitions(Integer value);

      public abstract Builder setReadQuery(String value);

      public abstract Builder setConnectionProperties(String value);

      public abstract Builder setConnectionInitSql(List<String> value);

      public abstract Builder setFetchSize(Integer value);

      public abstract Builder setOutputParallelization(Boolean value);

      public abstract Builder setDisableAutoCommit(Boolean value);

      public abstract Builder setDriverJars(String value);

      public abstract Builder setSecretManager(String value);

      public abstract JdbcReadSchemaTransformConfiguration build();
    }
  }
}
