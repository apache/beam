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
package org.apache.beam.sdk.io.clickhouse;

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.insert.InsertResponse;
import com.clickhouse.client.api.query.GenericRecord;
import com.clickhouse.client.api.query.Records;
import com.clickhouse.data.ClickHouseFormat;
import com.google.auto.value.AutoValue;
import java.io.ByteArrayOutputStream;
import java.io.Serializable;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import org.apache.beam.sdk.io.clickhouse.TableSchema.ColumnType;
import org.apache.beam.sdk.io.clickhouse.TableSchema.DefaultType;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.logicaltypes.FixedBytes;
import org.apache.beam.sdk.schemas.logicaltypes.FixedPrecisionNumeric;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.transforms.Select;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.util.BackOff;
import org.apache.beam.sdk.util.BackOffUtils;
import org.apache.beam.sdk.util.FluentBackoff;
import org.apache.beam.sdk.util.ReleaseInfo;
import org.apache.beam.sdk.util.Sleeper;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PDone;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.annotations.VisibleForTesting;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Strings;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An IO for bounded reads from and writes to ClickHouse.
 *
 * <p>See {@link #read(String, String, Properties)} for reads producing schema-aware {@link Row}s.
 *
 * <h3>Writing to ClickHouse</h3>
 *
 * <p>To write to ClickHouse, use {@link ClickHouseIO#write(String, String, String)}, which writes
 * elements from input {@link PCollection}. It's required that your ClickHouse cluster already has
 * table you are going to insert into.
 *
 * <pre>{@code
 * // New way (recommended):
 * Properties props = new Properties();
 * props.setProperty("user", "admin");
 * props.setProperty("password", "secret");
 *
 * pipeline
 *   .apply(...)
 *   .apply(
 *     ClickHouseIO.<POJO>write("http://localhost:8123", "default", "my_table")
 *       .withProperties(props));
 *
 * // Old way (deprecated):
 * pipeline
 *   .apply(...)
 *   .apply(
 *     ClickHouseIO.<POJO>write("jdbc:clickhouse://localhost:8123/default", "my_table"));
 * }</pre>
 *
 * <p>Optionally, you can provide connection settings, for instance, specify insert block size with
 * {@link Write#withMaxInsertBlockSize(long)}, or configure number of retries with {@link
 * Write#withMaxRetries(int)}.
 *
 * <h4>Deduplication</h4>
 *
 * <p>Deduplication is performed by ClickHouse if inserting to <a
 * href="https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication">ReplicatedMergeTree</a>
 * or <a
 * href="https://clickhouse.com/docs/engines/table-engines/special/distributed">Distributed</a>
 * table on top of ReplicatedMergeTree. Without replication, inserting into regular MergeTree can
 * produce duplicates, if insert fails, and then successfully retries. However, each block is
 * inserted atomically, and you can configure block size with {@link
 * Write#withMaxInsertBlockSize(long)}.
 *
 * <p>Deduplication is performed using checksums of inserted blocks. For <a
 * href="https://clickhouse.com/docs/engines/table-engines/mergetree-family/shared-merge-tree">SharedMergeTree</a>
 * tables in ClickHouse Cloud, deduplication behavior is similar to ReplicatedMergeTree. For more
 * information about deduplication, please visit the <a
 * href="https://clickhouse.com/docs/guides/developer/deduplication">Deduplication strategies
 * documentation</a>
 *
 * <h4>User agent</h4>
 *
 * <p>The connector automatically sets the ClickHouse client name to {@code Apache Beam/<version>},
 * which is visible in {@code system.query_log.client_name}. If you set the {@code client_name}
 * connection property, it is appended after the Beam identifier, for example:
 *
 * <pre>{@code
 * Properties props = new Properties();
 * props.setProperty("client_name", "MyApp/1.0");
 * // Results in: "Apache Beam/<version> MyApp/1.0"
 * }</pre>
 *
 * <h4>Mapping between Beam and ClickHouse types</h4>
 *
 * <table summary="Type mapping">
 * <tr><th>ClickHouse</th> <th>Beam</th></tr>
 * <tr><td>{@link TableSchema.TypeName#FLOAT32}</td> <td>{@link Schema.TypeName#FLOAT}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#FLOAT64}</td> <td>{@link Schema.TypeName#DOUBLE}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#FIXEDSTRING}</td> <td>{@link FixedBytes}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#INT8}</td> <td>{@link Schema.TypeName#BYTE}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#INT16}</td> <td>{@link Schema.TypeName#INT16}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#INT32}</td> <td>{@link Schema.TypeName#INT32}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#INT64}</td> <td>{@link Schema.TypeName#INT64}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#STRING}</td> <td>{@link Schema.TypeName#STRING}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#UINT8}</td> <td>{@link Schema.TypeName#INT16}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#UINT16}</td> <td>{@link Schema.TypeName#INT32}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#UINT32}</td> <td>{@link Schema.TypeName#INT64}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#UINT64}</td> <td>{@link Schema.TypeName#INT64}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#DATE}</td> <td>{@link Schema.TypeName#DATETIME}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#DATETIME}</td> <td>{@link Schema.TypeName#DATETIME}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#DATETIME64}</td> <td>{@link Schema.TypeName#DATETIME} (precision &le; 3), {@link SqlTypes#TIMESTAMP} (4&ndash;6), or {@link NanosInstant} (&ge; 7)</td></tr>
 * <tr><td>{@link TableSchema.TypeName#DECIMAL}</td> <td>{@link FixedPrecisionNumeric}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#ARRAY}</td> <td>{@link Schema.TypeName#ARRAY}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#ENUM8}</td> <td>{@link Schema.TypeName#STRING}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#ENUM16}</td> <td>{@link Schema.TypeName#STRING}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#BOOL}</td> <td>{@link Schema.TypeName#BOOLEAN}</td></tr>
 * <tr><td>{@link TableSchema.TypeName#TUPLE}</td> <td>{@link Schema.TypeName#ROW}</td></tr>
 * </table>
 *
 * <p>{@code Decimal(P, S)} columns accept {@link java.math.BigDecimal} values. Fractional digits
 * beyond the column scale are truncated toward zero, matching ClickHouse's own handling of excess
 * fraction. A value whose truncated result still exceeds the column's declared range is rejected
 * with an {@link IllegalArgumentException} rather than written.
 *
 * <p>Nullable row columns are supported through <a
 * href="https://clickhouse.com/docs/sql-reference/data-types/nullable">Nullable type</a> in
 * ClickHouse. <a href="https://clickhouse.com/docs/sql-reference/data-types/LowCardinality">Low
 * cardinality hint </a> is supported through LowCardinality DataType in ClickHouse.
 *
 * <p>Nested rows should be unnested using {@link Select#flattenedSchema()}. Type casting should be
 * done using {@link org.apache.beam.sdk.schemas.transforms.Cast} before {@link ClickHouseIO}.
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class ClickHouseIO {

  public static final long DEFAULT_MAX_INSERT_BLOCK_SIZE = 1000000;
  public static final int DEFAULT_MAX_RETRIES = 5;
  public static final Duration DEFAULT_MAX_CUMULATIVE_BACKOFF = Duration.standardDays(1000);
  public static final Duration DEFAULT_INITIAL_BACKOFF = Duration.standardSeconds(5);

  /**
   * Creates a write transform using a JDBC URL format.
   *
   * <p><b>Deprecated:</b> Use {@link #write(String, String, String)} instead with separate URL,
   * database, and table parameters.
   *
   * <p>This method is provided for backward compatibility. It parses the JDBC URL to extract the
   * connection URL, database name, and any connection properties specified in the query string.
   * Properties can be overridden later using {@link Write#withProperties(Properties)}.
   *
   * <p>Example:
   *
   * <pre>{@code
   * // Old way (deprecated):
   * ClickHouseIO.write("jdbc:clickhouse://localhost:8123/mydb?user=admin&password=secret", "table")
   *
   * // New way:
   * ClickHouseIO.write("http://localhost:8123", "mydb", "table")
   *   .withProperties(props)
   * }</pre>
   *
   * <p><b>Property Precedence:</b> Properties from the JDBC URL can be overridden by calling {@link
   * Write#withProperties(Properties)}. Later calls to withProperties() override earlier settings.
   *
   * @param jdbcUrl JDBC connection URL (e.g., jdbc:clickhouse://host:port/database?param=value)
   * @param table table name
   * @return a {@link PTransform} writing data to ClickHouse
   * @deprecated Use {@link #write(String, String, String)} with explicit URL, database, and table
   */
  @Deprecated
  public static <T> Write<T> write(String jdbcUrl, String table) {
    ClickHouseJdbcUrlParser.ParsedJdbcUrl parsed = ClickHouseJdbcUrlParser.parse(jdbcUrl);

    return new AutoValue_ClickHouseIO_Write.Builder<T>()
        .clickHouseUrl(parsed.getClickHouseUrl())
        .database(parsed.getDatabase())
        .table(table)
        .properties(parsed.getProperties()) // Start with JDBC URL properties
        .maxInsertBlockSize(DEFAULT_MAX_INSERT_BLOCK_SIZE)
        .initialBackoff(DEFAULT_INITIAL_BACKOFF)
        .maxRetries(DEFAULT_MAX_RETRIES)
        .maxCumulativeBackoff(DEFAULT_MAX_CUMULATIVE_BACKOFF)
        .build()
        .withInsertDeduplicate(true)
        .withInsertDistributedSync(true);
  }

  public static <T> Write<T> write(String clickHouseUrl, String database, String table) {
    return new AutoValue_ClickHouseIO_Write.Builder<T>()
        .clickHouseUrl(clickHouseUrl)
        .database(database)
        .table(table)
        .properties(new Properties())
        .maxInsertBlockSize(DEFAULT_MAX_INSERT_BLOCK_SIZE)
        .initialBackoff(DEFAULT_INITIAL_BACKOFF)
        .maxRetries(DEFAULT_MAX_RETRIES)
        .maxCumulativeBackoff(DEFAULT_MAX_CUMULATIVE_BACKOFF)
        .build()
        .withInsertDeduplicate(true)
        .withInsertDistributedSync(true);
  }

  /**
   * Creates a bounded read with an HTTP(S) endpoint, database, and connection properties.
   * Credentials and client options belong in properties, not in the endpoint URL. This method does
   * not connect to ClickHouse.
   */
  public static Read read(String clickHouseUrl, String database, Properties properties) {
    checkArgument(clickHouseUrl != null, "ClickHouse endpoint must not be null");
    try {
      URI endpoint = new URI(clickHouseUrl);
      checkArgument(
          ("http".equals(endpoint.getScheme()) || "https".equals(endpoint.getScheme()))
              && endpoint.getHost() != null
              && endpoint.getRawUserInfo() == null
              && endpoint.getRawQuery() == null
              && endpoint.getRawFragment() == null
              && (endpoint.getPath().isEmpty() || "/".equals(endpoint.getPath()))
              && endpoint.getPort() >= -1
              && endpoint.getPort() <= 65535,
          "ClickHouse endpoint must be an HTTP(S) host with optional port, without credentials, database path, query, or fragment");
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException("Invalid ClickHouse endpoint syntax");
    }
    checkArgument(database != null && !database.trim().isEmpty(), "Database must not be blank");
    checkArgument(properties != null, "Connection properties must not be null");
    return new AutoValue_ClickHouseIO_Read.Builder()
        .clickHouseUrl(clickHouseUrl)
        .database(database)
        .connectionProperties(copyReadProperties(properties))
        .build();
  }

  /**
   * Immutable partition configuration; factories can support additional key types in the future.
   */
  public abstract static class PartitionStrategy implements Serializable {
    PartitionStrategy() {}

    /** Creates inclusive integer ranges for a non-nullable Int32 or Int64 partition column. */
    public static PartitionStrategy longRange(String column, long lowerBound, long upperBound) {
      return new AutoValue_ClickHouseIO_LongRange.Builder()
          .column(column)
          .lowerBound(lowerBound)
          .upperBound(upperBound)
          .numPartitions(1)
          .build();
    }

    /** Sets the requested number of partitions, capped at the number of integer values. */
    public abstract PartitionStrategy withNumPartitions(int count);

    abstract String column();

    abstract int numPartitions();

    abstract void validate();

    abstract Iterable<ClickHouseReadRange> ranges();

    abstract void populateDisplayData(DisplayData.Builder builder);
  }

  @AutoValue
  abstract static class LongRange extends PartitionStrategy {
    abstract long lowerBound();

    abstract long upperBound();

    abstract Builder toBuilder();

    @Override
    public PartitionStrategy withNumPartitions(int count) {
      return toBuilder().numPartitions(count).build();
    }

    @Override
    void validate() {
      Read.requireReadName(column(), "Partition column name");
      ClickHouseRangePartitioner.effectivePartitionCount(
          ClickHouseRangePartitioner.inclusiveCardinality(lowerBound(), upperBound()),
          numPartitions());
    }

    @Override
    Iterable<ClickHouseReadRange> ranges() {
      return ClickHouseRangePartitioner.partition(lowerBound(), upperBound(), numPartitions());
    }

    @Override
    void populateDisplayData(DisplayData.Builder builder) {
      builder.add(DisplayData.item("partitionColumn", column()));
      builder.add(DisplayData.item("lowerBound", lowerBound()));
      builder.add(DisplayData.item("upperBound", upperBound()));
      builder.add(DisplayData.item("numPartitions", (long) numPartitions()));
    }

    @Override
    public final String toString() {
      return "ClickHouseIO.PartitionStrategy.longRange";
    }

    @AutoValue.Builder
    abstract static class Builder {
      abstract Builder column(String column);

      abstract Builder lowerBound(long lower);

      abstract Builder upperBound(long upper);

      abstract Builder numPartitions(int count);

      abstract LongRange build();
    }
  }

  private static Properties copyReadProperties(Properties source) {
    Properties copy = new Properties();
    for (String name : source.stringPropertyNames()) {
      copy.setProperty(name, source.getProperty(name));
    }
    return copy;
  }

  /**
   * A bounded read producing {@link Row}s with a caller-supplied schema.
   *
   * <p>Query mode executes caller-supplied SQL as a single read. Table mode selects the schema's
   * fields in schema order and partitions the configured inclusive interval. The partition column
   * need not appear in the output schema. A schema is required in both modes; pipeline construction
   * does not connect to ClickHouse. Result metadata and values are validated when workers read
   * them. Table metadata and the partition column are validated in a runtime planning step before
   * partition descriptors are emitted; the runner may retry this step.
   *
   * <h3>Single-query reads</h3>
   *
   * <p>Supply the expected output schema and SQL. Query mode executes the SQL unchanged and does
   * not split it into parallel queries. Result columns bind by exact name, rather than position;
   * extra result columns are ignored.
   *
   * <pre>{@code
   * Schema eventSchema = Schema.builder()
   *     .addInt64Field("id")
   *     .addStringField("event_type")
   *     .build();
   * Properties properties = new Properties();
   * properties.setProperty("user", "beam_reader");
   *
   * PCollection<Row> events = pipeline.apply(
   *     ClickHouseIO.read("http://localhost:8123", "default", properties)
   *         .withQuery("SELECT id, event_type FROM events WHERE id >= 0 AND id <= 100")
   *         .withSchema(eventSchema));
   * }</pre>
   *
   * <h3>Partitioned table reads</h3>
   *
   * <p>The schema selects the retrieved columns and their expected types, without SQL casts. Table
   * and column names are quoted as identifiers, not interpreted as SQL expressions. For example,
   * the following reads only {@code event_type}, using {@code id} to partition the inclusive
   * interval {@code [0, 100]}:
   *
   * <pre>{@code
   * Schema projectedSchema = Schema.builder().addStringField("event_type").build();
   * PCollection<Row> events = pipeline.apply(
   *     ClickHouseIO.read("http://localhost:8123", "default", properties)
   *         .withTable("events")
   *         .withSchema(projectedSchema)
   *         .withPartitioning(PartitionStrategy.longRange("id", 0L, 100L)
   *             .withNumPartitions(4)));
   * }</pre>
   *
   * <p>Only non-nullable ClickHouse {@code Int32} and {@code Int64} partition columns are
   * supported. Both bounds restrict the rows read, even with one partition. Equal bounds select one
   * key. Rows outside the bounds are excluded; callers reading a whole table must choose bounds
   * covering the intended data. The final partition includes the upper bound; intermediate upper
   * bounds are exclusive. For the example above the predicates are {@code id >= 0 AND id < 25},
   * {@code id >= 25 AND id < 50}, {@code id >= 50 AND id < 75}, and {@code id >= 75 AND id <= 100}.
   *
   * <p>Partition count must be positive and is capped at the interval's integer cardinality. As a
   * v1 implementation restriction, inclusive cardinality must fit in a signed Java {@code long}.
   * Partitions are generated at runtime without materializing them in the pipeline graph. Automatic
   * bounds discovery and dynamic splitting are not supported. Partitions use equal-width key
   * ranges, which may contain uneven numbers of rows. Concurrent execution depends on the runner,
   * and database scan efficiency depends on the table's sorting key and query planning.
   *
   * <h3>Supported output types</h3>
   *
   * <table>
   * <caption>ClickHouse read type mappings</caption>
   * <tr><th scope="col">ClickHouse type</th><th scope="col">Beam field type</th></tr>
   * <tr><td>Int8</td><td>BYTE</td></tr>
   * <tr><td>Int16, UInt8</td><td>INT16</td></tr>
   * <tr><td>Int32, UInt16</td><td>INT32</td></tr>
   * <tr><td>Int64, UInt32</td><td>INT64</td></tr>
   * <tr><td>Float32</td><td>FLOAT</td></tr>
   * <tr><td>Float64</td><td>DOUBLE</td></tr>
   * <tr><td>String</td><td>STRING</td></tr>
   * <tr><td>Bool</td><td>BOOLEAN</td></tr>
   * <tr><td>Date</td><td>DATETIME: calendar date at midnight UTC</td></tr>
   * <tr><td>DateTime</td><td>DATETIME: the corresponding instant, at second precision</td></tr>
   * </table>
   *
   * <p>Nullable source columns require nullable Beam fields; non-nullable sources may bind to
   * either nullable or non-nullable fields. Missing columns, incompatible types, unexpected nulls,
   * and unsupported selected types fail the read, including metadata validation for empty results.
   * There is no implicit numeric widening. FixedString, UInt64, Decimal, DateTime64, complex types,
   * DateTime32, and LowCardinality or aggregate wrappers are unsupported. FixedString is deferred
   * because the client decoder does not preserve arbitrary bytes. Read type support is narrower
   * than write type support.
   *
   * <h3>Consistency and connection settings</h3>
   *
   * <p>On a stable dataset, partitions cover the configured interval without gaps or overlaps and
   * preserve duplicate rows. Independently executed partition queries do not share a globally
   * consistent snapshot. Concurrent inserts, deletes, or partition-key changes may cause omissions
   * or duplicate observations. Output order is unspecified.
   *
   * <p>Directly supplied credentials may be serialized into the pipeline graph. Display data omits
   * raw SQL and connection properties. Worker failures preserve original client/server causes,
   * which may contain SQL or configuration values; avoid embedding secrets in SQL literals and
   * restrict access to pipeline graphs and error logs. Endpoint validation and property-conflict
   * errors omit supplied values.
   *
   * <p>The connector does not restart queries internally. Client request retries, if configured,
   * occur before a query response is returned. Failures after row emission propagate to Beam's
   * bundle retry mechanism; mutable data may yield different results when a query is re-executed.
   */
  @AutoValue
  public abstract static class Read extends PTransform<PBegin, PCollection<Row>> {
    abstract String clickHouseUrl();

    abstract String database();

    abstract Properties connectionProperties();

    abstract @Nullable String query();

    abstract @Nullable String table();

    abstract @Nullable Schema schema();

    abstract @Nullable PartitionStrategy partitioning();

    abstract Builder toBuilder();

    /**
     * Adds connection properties, retaining a defensive copy including inherited string properties.
     * Conflicting values for an existing key are rejected, following the write API's convention.
     * Repeating the same value is allowed. Error messages omit values.
     */
    public Read withProperties(Properties properties) {
      checkArgument(properties != null, "Connection properties must not be null");
      Properties merged = copyReadProperties(connectionProperties());
      for (String key : properties.stringPropertyNames()) {
        String existing = merged.getProperty(key);
        String supplied = properties.getProperty(key);
        checkArgument(
            existing == null || existing.equals(supplied),
            "Connection property conflict for key '%s'; use one consistent value",
            key);
        merged.setProperty(key, supplied);
      }
      return toBuilder().connectionProperties(merged).build();
    }

    /** Returns a defensive copy of the configured connection properties. */
    public final Properties properties() {
      return copyReadProperties(connectionProperties());
    }

    /**
     * Sets caller-supplied SQL for a single read. Mutually exclusive with table mode.
     *
     * <p>Result column names must be unique, including columns not selected by the output schema.
     * Use SQL aliases to disambiguate duplicate names.
     */
    public Read withQuery(String query) {
      return toBuilder().query(query).build();
    }

    /**
     * Sets an unqualified table name in the configured database. A partition strategy is required
     * in table mode.
     */
    public Read withTable(String table) {
      return toBuilder().table(table).build();
    }

    /**
     * Sets the required output schema. In table mode, its fields also select the columns to
     * retrieve in schema order. Types describe expected values rather than requesting SQL casts.
     * FixedString is unsupported for reads in v1 because the client decoder does not preserve
     * arbitrary bytes.
     */
    public Read withSchema(Schema schema) {
      return toBuilder().schema(schema).build();
    }

    /** Sets table-mode partitioning independently of the selected output columns. */
    public Read withPartitioning(PartitionStrategy partitioning) {
      return toBuilder().partitioning(partitioning).build();
    }

    /** Validates locally available settings without contacting ClickHouse. */
    void validateConfiguration() {
      checkArgument(schema() != null, "A caller-supplied Beam schema is required");
      checkArgument(
          schema().getFieldCount() > 0, "The output schema must contain at least one field");
      ClickHouseRowReader.validateSchema(schema());
      for (Schema.Field field : schema().getFields()) {
        requireReadName(field.getName(), "Output field name");
      }
      checkArgument(
          (query() != null) != (table() != null),
          "Exactly one of withQuery() or withTable() must be specified");
      if (query() != null) {
        checkArgument(!query().trim().isEmpty(), "Read query must not be blank");
        checkArgument(partitioning() == null, "Partition options are valid only with withTable()");
        return;
      }
      requireReadName(table(), "Table name");
      checkArgument(partitioning() != null, "Table reads require a partition strategy");
      partitioning().validate();
    }

    private static void requireReadName(@Nullable String name, String description) {
      checkArgument(name != null && !name.trim().isEmpty(), "%s must not be blank", description);
      checkArgument(name.indexOf('\0') < 0, "%s must not contain a NUL character", description);
    }

    @Override
    public PCollection<Row> expand(PBegin input) {
      validateConfiguration();
      return input
          .apply("PlanRead", new ClickHouseReadPartitions(this))
          .apply("ReadClickHouse", ParDo.of(new ClickHouseReadFn(this)))
          .setRowSchema(schema());
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      builder.add(DisplayData.item("url", clickHouseUrl()));
      builder.add(DisplayData.item("database", database()));
      builder.add(DisplayData.item("readMode", query() != null ? "query" : "table"));
      // Raw SQL and connection properties may contain secrets; omit both from display data.
      if (table() != null) {
        builder.add(DisplayData.item("table", table()));
      }
      if (partitioning() != null) {
        partitioning().populateDisplayData(builder);
      }
    }

    @Override
    public final String toString() {
      return "ClickHouseIO.Read";
    }

    @AutoValue.Builder
    abstract static class Builder {
      abstract Builder clickHouseUrl(String url);

      abstract Builder database(String database);

      abstract Builder connectionProperties(Properties properties);

      abstract Builder query(String query);

      abstract Builder table(String table);

      abstract Builder schema(Schema schema);

      abstract Builder partitioning(PartitionStrategy partitioning);

      abstract Read build();
    }
  }

  /** A {@link PTransform} to write to ClickHouse. */
  @AutoValue
  public abstract static class Write<T> extends PTransform<PCollection<T>, PDone> {

    public abstract String clickHouseUrl();

    public abstract String database();

    public abstract String table();

    public abstract Properties properties();

    public abstract long maxInsertBlockSize();

    public abstract int maxRetries();

    public abstract Duration maxCumulativeBackoff();

    public abstract Duration initialBackoff();

    public abstract @Nullable TableSchema tableSchema();

    public abstract @Nullable Boolean insertDistributedSync();

    public abstract @Nullable Long insertQuorum();

    public abstract @Nullable Boolean insertDeduplicate();

    abstract Builder<T> toBuilder();

    @Override
    public PDone expand(PCollection<T> input) {

      Properties properties = properties();
      set(properties, "client_name", buildClientName(properties));

      TableSchema tableSchema = tableSchema();
      if (tableSchema == null) {
        tableSchema = getTableSchema(clickHouseUrl(), database(), table(), properties);
      }

      set(properties, "max_insert_block_size", maxInsertBlockSize());
      set(properties, "insert_quorum", insertQuorum());
      set(properties, "insert_distributed_sync", insertDistributedSync());
      set(properties, "insert_deduplication", insertDeduplicate());

      WriteFn<T> fn =
          new AutoValue_ClickHouseIO_WriteFn.Builder<T>()
              .clickHouseUrl(clickHouseUrl())
              .database(database())
              .table(table())
              .maxInsertBlockSize(maxInsertBlockSize())
              .schema(tableSchema)
              .properties(properties)
              .initialBackoff(initialBackoff())
              .maxCumulativeBackoff(maxCumulativeBackoff())
              .maxRetries(maxRetries())
              .build();

      input.apply(ParDo.of(fn));

      return PDone.in(input.getPipeline());
    }

    /**
     * The maximum block size for insertion, if we control the creation of blocks for insertion.
     *
     * @param value number of rows
     * @return a {@link PTransform} writing data to ClickHouse
     * @see <a
     *     href="https://clickhouse.com/docs/operations/settings/settings#max_insert_block_size">ClickHouse
     *     documentation</a>
     */
    public Write<T> withMaxInsertBlockSize(long value) {
      return toBuilder().maxInsertBlockSize(value).build();
    }

    /**
     * If setting is enabled, insert query into distributed waits until data will be sent to all
     * nodes in cluster.
     *
     * @param value true to enable, null for server default
     * @return a {@link PTransform} writing data to ClickHouse
     */
    public Write<T> withInsertDistributedSync(@Nullable Boolean value) {
      return toBuilder().insertDistributedSync(value).build();
    }

    /**
     * For INSERT queries in the replicated table, wait writing for the specified number of replicas
     * and linearize the addition of the data. 0 - disabled.
     *
     * <p>This setting is disabled in default server settings.
     *
     * @param value number of replicas, 0 for disabling, null for server default
     * @return a {@link PTransform} writing data to ClickHouse
     * @see <a
     *     href="https://clickhouse.com/docs/operations/settings/settings#insert_quorum">ClickHouse
     *     documentation</a>
     */
    public Write<T> withInsertQuorum(@Nullable Long value) {
      return toBuilder().insertQuorum(value).build();
    }

    /**
     * For INSERT queries in the replicated table, specifies that deduplication of inserting blocks
     * should be performed.
     *
     * <p>Enabled by default. Shouldn't be disabled unless your input has duplicate blocks, and you
     * don't want to deduplicate them.
     *
     * @param value true to enable, null for server default
     * @return a {@link PTransform} writing data to ClickHouse
     */
    public Write<T> withInsertDeduplicate(Boolean value) {
      return toBuilder().insertDeduplicate(value).build();
    }

    /**
     * Maximum number of retries per insert.
     *
     * <p>See {@link FluentBackoff#withMaxRetries}.
     *
     * @param value maximum number of retries
     * @return a {@link PTransform} writing data to ClickHouse
     */
    public Write<T> withMaxRetries(int value) {
      return toBuilder().maxRetries(value).build();
    }

    /**
     * Limits total time spent in backoff.
     *
     * <p>See {@link FluentBackoff#withMaxCumulativeBackoff}.
     *
     * @param value maximum duration
     * @return a {@link PTransform} writing data to ClickHouse
     */
    public Write<T> withMaxCumulativeBackoff(Duration value) {
      return toBuilder().maxCumulativeBackoff(value).build();
    }

    /**
     * Set initial backoff duration.
     *
     * <p>See {@link FluentBackoff#withInitialBackoff}.
     *
     * @param value initial duration
     * @return a {@link PTransform} writing data to ClickHouse
     */
    public Write<T> withInitialBackoff(Duration value) {
      return toBuilder().initialBackoff(value).build();
    }

    /**
     * Set TableSchema. If not set, then TableSchema will be fetched from clickhouse server itself
     *
     * @param tableSchema schema of Table in which rows are going to be inserted
     * @return a {@link PTransform} writing data to ClickHouse
     */
    public Write<T> withTableSchema(@Nullable TableSchema tableSchema) {
      return toBuilder().tableSchema(tableSchema).build();
    }

    /**
     * Set connection properties (user, password, etc.).
     *
     * <p><b>Important:</b> If using the deprecated JDBC URL-based {@link #write(String, String)}
     * method, this will fail if any properties specified here conflict with properties already
     * extracted from the JDBC URL. This prevents accidental property conflicts.
     *
     * <p>For the new API {@link #write(String, String, String)}, properties can be set freely since
     * there are no URL-embedded properties to conflict with.
     *
     * @param properties connection properties
     * @return a {@link PTransform} writing data to ClickHouse
     * @throws IllegalArgumentException if properties is null or if any property conflicts with
     *     existing properties (e.g., from JDBC URL)
     */
    public Write<T> withProperties(Properties properties) {
      if (properties == null) {
        throw new IllegalArgumentException("Properties cannot be null");
      }

      // Check for conflicts with existing properties
      Properties existing = properties();
      for (String key : properties.stringPropertyNames()) {
        if (existing.containsKey(key)) {
          String existingValue = existing.getProperty(key);
          String newValue = properties.getProperty(key);
          if (!existingValue.equals(newValue)) {
            throw new IllegalArgumentException(
                String.format(
                    "Property conflict: '%s' is already set to '%s' (likely from JDBC URL), "
                        + "but attempting to set it to '%s'. "
                        + "Please use either JDBC URL properties OR withProperties(), not both for the same keys.",
                    key, existingValue, newValue));
          }
        }
      }

      // Merge properties: new properties are added to existing ones
      Properties merged = new Properties();
      merged.putAll(existing);
      merged.putAll(properties);
      return toBuilder().properties(merged).build();
    }

    /** Builder for {@link Write}. */
    @AutoValue.Builder
    abstract static class Builder<T> {

      public abstract Builder<T> clickHouseUrl(String clickHouseUrl);

      public abstract Builder<T> database(String database);

      public abstract Builder<T> table(String table);

      public abstract Builder<T> maxInsertBlockSize(long maxInsertBlockSize);

      public abstract Builder<T> tableSchema(TableSchema tableSchema);

      public abstract Builder<T> insertDistributedSync(Boolean insertDistributedSync);

      public abstract Builder<T> insertQuorum(Long insertQuorum);

      public abstract Builder<T> insertDeduplicate(Boolean insertDeduplicate);

      public abstract Builder<T> properties(Properties properties);

      public abstract Builder<T> maxRetries(int maxRetries);

      public abstract Builder<T> maxCumulativeBackoff(Duration maxCumulativeBackoff);

      public abstract Builder<T> initialBackoff(Duration initialBackoff);

      public abstract Write<T> build();
    }

    private static void set(Properties properties, String param, Object value) {
      if (value != null) {
        properties.put(param, value);
      }
    }
  }

  @AutoValue
  abstract static class WriteFn<T> extends DoFn<T, Void> {

    private static final Logger LOG = LoggerFactory.getLogger(WriteFn.class);
    private static final String RETRY_ATTEMPT_LOG =
        "Error writing to ClickHouse. Retry attempt[{}]";

    private Client client;
    private FluentBackoff retryBackoff;
    private final List<Row> buffer = new ArrayList<>();
    private final Distribution batchSize = Metrics.distribution(Write.class, "batch_size");
    private final Counter retries = Metrics.counter(Write.class, "retries");

    // TODO: This should be the same as resolved so that Beam knows which fields
    // are being accessed. Currently Beam only supports wildcard descriptors.
    // Once https://github.com/apache/beam/issues/18903 is fixed, fix this.
    @FieldAccess("filterFields")
    final FieldAccessDescriptor fieldAccessDescriptor = FieldAccessDescriptor.withAllFields();

    public abstract String clickHouseUrl();

    public abstract String database();

    public abstract String table();

    public abstract long maxInsertBlockSize();

    public abstract int maxRetries();

    public abstract Duration maxCumulativeBackoff();

    public abstract Duration initialBackoff();

    public abstract TableSchema schema();

    public abstract Properties properties();

    @VisibleForTesting
    static String insertSql(TableSchema schema, String table) {
      String columnsStr =
          schema.columns().stream()
              .filter(x -> !x.materializedOrAlias())
              .map(x -> quoteIdentifier(x.name()))
              .collect(Collectors.joining(", "));
      return "INSERT INTO " + quoteIdentifier(table) + " (" + columnsStr + ")";
    }

    @Setup
    public void setup() throws Exception {

      String user = properties().getProperty("user", "default");
      String password = properties().getProperty("password", "");

      // add the options to the client builder
      Map<String, String> options =
          properties().stringPropertyNames().stream()
              .filter(key -> !key.equals("user") && !key.equals("password"))
              .collect(Collectors.toMap(key -> key, properties()::getProperty));

      // Create ClickHouse Java Client
      Client.Builder clientBuilder =
          new Client.Builder()
              .addEndpoint(clickHouseUrl())
              .setUsername(user)
              .setPassword(password)
              .setDefaultDatabase(database())
              .setOptions(options)
              .setClientName(properties().getProperty("client_name"));

      // Add optional compression if specified in properties
      String compress = properties().getProperty("compress", "false");
      if (Boolean.parseBoolean(compress)) {
        clientBuilder.compressServerResponse(true);
        clientBuilder.compressClientRequest(true);
      }

      client = clientBuilder.build();

      retryBackoff =
          FluentBackoff.DEFAULT
              .withMaxRetries(maxRetries())
              .withMaxCumulativeBackoff(maxCumulativeBackoff())
              .withInitialBackoff(initialBackoff());
    }

    @Teardown
    public void tearDown() throws Exception {
      if (client != null) {
        client.close();
      }
    }

    @StartBundle
    public void startBundle() {
      buffer.clear();
    }

    @FinishBundle
    public void finishBundle() throws Exception {
      flush();
    }

    @ProcessElement
    public void processElement(@FieldAccess("filterFields") @Element Row input) throws Exception {
      buffer.add(input);

      if (buffer.size() >= maxInsertBlockSize()) {
        flush();
      }
    }

    private void flush() throws Exception {
      BackOff backOff = retryBackoff.backoff();
      int attempt = 0;

      if (buffer.isEmpty()) {
        return;
      }

      batchSize.update(buffer.size());

      // Serialize rows to RowBinary format
      ByteArrayOutputStream byteStream = new ByteArrayOutputStream();

      // Wrap ByteArrayOutputStream with ClickHouseOutputStream
      try (com.clickhouse.data.ClickHouseOutputStream outputStream =
          com.clickhouse.data.ClickHouseOutputStream.of(byteStream)) {
        for (Row row : buffer) {
          ClickHouseWriter.writeRow(outputStream, schema(), row);
        }
        outputStream.flush();
      }
      byte[] data = byteStream.toByteArray();

      while (true) {
        try {

          // Perform the insert using ClickHouse Java Client
          InsertResponse response =
              client
                  .insert(
                      table(), new java.io.ByteArrayInputStream(data), ClickHouseFormat.RowBinary)
                  .get();

          if (response != null) {
            LOG.debug(
                "Successfully inserted {} rows out of {} into table {}. total size written {} bytes",
                response.getWrittenRows(),
                buffer.size(),
                table(),
                response.getWrittenBytes());
          } else {
            LOG.debug("Successfully inserted {} rows into table {}", buffer.size(), table());
          }

          buffer.clear();
          break;
        } catch (Exception e) {
          if (!BackOffUtils.next(Sleeper.DEFAULT, backOff)) {
            throw new RuntimeException("Failed to write to ClickHouse after retries", e);
          } else {
            retries.inc();
            LOG.warn(RETRY_ATTEMPT_LOG, attempt, e);
            attempt++;
          }
        }
      }
    }

    @AutoValue.Builder
    abstract static class Builder<T> {

      public abstract Builder<T> clickHouseUrl(String clickHouseUrl);

      public abstract Builder<T> database(String database);

      public abstract Builder<T> table(String table);

      public abstract Builder<T> maxInsertBlockSize(long maxInsertBlockSize);

      public abstract Builder<T> schema(TableSchema schema);

      public abstract Builder<T> properties(Properties properties);

      public abstract Builder<T> maxRetries(int maxRetries);

      public abstract Builder<T> maxCumulativeBackoff(Duration maxCumulativeBackoff);

      public abstract Builder<T> initialBackoff(Duration initialBackoff);

      public abstract WriteFn<T> build();
    }
  }

  private static String tuplePreprocessing(String payload) {
    List<String> l =
        Arrays.stream(payload.trim().split(","))
            .map(s -> s.trim().replaceAll(" +", "' "))
            .collect(Collectors.toList());
    String content =
        String.join(",", l).trim().replaceAll("Tuple\\(", "Tuple('").replaceAll(",", ",'");
    return content;
  }

  /**
   * Returns {@link TableSchema} for a given table using JDBC URL format.
   *
   * <p><b>Deprecated:</b> Use {@link #getTableSchema(String, String, String, Properties)} instead
   * with separate URL, database, table, and properties parameters.
   *
   * <p>This method parses the JDBC URL to extract connection details and properties. For new code,
   * use the explicit parameter version for better clarity and control.
   *
   * <p>Example migration:
   *
   * <pre>{@code
   * // Old way (deprecated):
   * TableSchema schema = ClickHouseIO.getTableSchema(
   *     "jdbc:clickhouse://localhost:8123/mydb?user=admin", "my_table");
   *
   * // New way:
   * Properties props = new Properties();
   * props.setProperty("user", "admin");
   * TableSchema schema = ClickHouseIO.getTableSchema(
   *     "http://localhost:8123", "mydb", "my_table", props);
   * }</pre>
   *
   * @param jdbcUrl JDBC connection URL (e.g., jdbc:clickhouse://host:port/database?param=value)
   * @param table table name
   * @return table schema
   * @deprecated Use {@link #getTableSchema(String, String, String, Properties)} with explicit
   *     parameters
   */
  @Deprecated
  public static TableSchema getTableSchema(String jdbcUrl, String table) {
    ClickHouseJdbcUrlParser.ParsedJdbcUrl parsed = ClickHouseJdbcUrlParser.parse(jdbcUrl);
    return getTableSchema(
        parsed.getClickHouseUrl(), parsed.getDatabase(), table, parsed.getProperties());
  }

  /**
   * Returns {@link TableSchema} for a given table using ClickHouse Java Client.
   *
   * @param clickHouseUrl ClickHouse connection url
   * @param database ClickHouse database
   * @param table table name
   * @param properties connection properties
   * @return table schema
   * @since 2.72.0
   */
  public static TableSchema getTableSchema(
      String clickHouseUrl, String database, String table, Properties properties) {
    List<TableSchema.Column> columns = new ArrayList<>();

    try {
      String user = properties.getProperty("user", "default");
      String password = properties.getProperty("password", "");

      // Create ClickHouse Java Client
      Client.Builder clientBuilder =
          new Client.Builder()
              .addEndpoint(clickHouseUrl)
              .setUsername(user)
              .setPassword(password)
              .setDefaultDatabase(database)
              .setClientName(buildClientName(properties));

      try (Client client = clientBuilder.build()) {
        String query = "DESCRIBE TABLE " + quoteIdentifier(table);

        try (Records records = client.queryRecords(query).get()) {
          for (GenericRecord record : records) {
            String name = record.getString("name");
            String type = record.getString("type");
            String defaultTypeStr = record.getString("default_type");
            String defaultExpression = record.getString("default_expression");

            ColumnType columnType;
            if (type.toLowerCase().trim().startsWith("tuple(")) {
              String content = tuplePreprocessing(type);
              columnType = ColumnType.parse(content);
            } else {
              columnType = ColumnType.parse(type);
            }
            DefaultType defaultType = DefaultType.parse(defaultTypeStr).orElse(null);

            Object defaultValue;
            if (DefaultType.DEFAULT.equals(defaultType)
                && !Strings.isNullOrEmpty(defaultExpression)) {
              defaultValue = ColumnType.parseDefaultExpression(columnType, defaultExpression);
            } else {
              defaultValue = null;
            }

            columns.add(TableSchema.Column.of(name, columnType, defaultType, defaultValue));
          }
        }
      }

      return TableSchema.of(columns.toArray(new TableSchema.Column[0]));
    } catch (Exception e) {
      throw new RuntimeException("Failed to get table schema for table: " + table, e);
    }
  }

  @VisibleForTesting
  static String buildClientName(Properties properties) {
    String beamAgent =
        String.format("Apache Beam/%s", ReleaseInfo.getReleaseInfo().getSdkVersion());
    String existingClientName = properties.getProperty("client_name");
    if (!Strings.isNullOrEmpty(existingClientName)) {
      return beamAgent + " " + existingClientName;
    }
    return beamAgent;
  }

  static String quoteIdentifier(String identifier) {
    String backslash = "\\\\";
    String quote = "\"";

    return quote + identifier.replaceAll(quote, backslash + quote) + quote;
  }
}
