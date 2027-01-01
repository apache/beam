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
package org.apache.beam.sdk.io.iceberg;

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.auto.value.AutoValue;
import com.google.common.base.Preconditions;
import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.io.Read;
import org.apache.beam.sdk.io.iceberg.cdc.IncrementalChangelogSource;
import org.apache.beam.sdk.io.iceberg.cdc.sink.WriteCdcRows;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Wait;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.transforms.windowing.DefaultTrigger;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.Row;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Type;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;

/**
 * A connector that reads and writes to <a href="https://iceberg.apache.org/">Apache Iceberg</a>
 * tables.
 *
 * <p>{@link IcebergIO} is offered as a Managed transform. This class is subject to change and
 * should not be used directly. Instead, use it like so:
 *
 * <pre>{@code
 * Map<String, Object> config = Map.of(
 *         "table", table,
 *         "catalog_name", name,
 *         "catalog_properties", Map.of(
 *                 "warehouse", warehouse_path,
 *                 "catalog-impl", "org.apache.iceberg.hive.HiveCatalog"),
 *         "config_properties", Map.of(
 *                 "hive.metastore.uris", metastore_uri));
 *
 *
 * ====== WRITE ======
 * pipeline
 *     .apply(Create.of(BEAM_ROWS))
 *     .apply(Managed.write(ICEBERG).withConfig(config));
 *
 *
 * ====== READ ======
 * pipeline
 *     .apply(Managed.read(ICEBERG).withConfig(config))
 *     .getSinglePCollection()
 *     .apply(ParDo.of(...));
 *
 *
 * ====== READ CDC ======
 * pipeline
 *     .apply(Managed.read(ICEBERG_CDC).withConfig(config))
 *     .getSinglePCollection()
 *     .apply(ParDo.of(...));
 * }</pre>
 *
 * Look for more detailed examples below.
 *
 * <h2>Configuration Options</h2>
 *
 * Please check the <a href="https://beam.apache.org/documentation/io/managed-io/">Managed IO
 * configuration page</a>
 *
 * <h3>Secret Placeholders</h3>
 *
 * <p>Instead of writing secrets such as a REST catalog token, a JDBC catalog password or storage
 * keys in plain text, values in {@code catalog_properties} and {@code config_properties} can
 * reference secrets in a secret manager with a placeholder such as {@code
 * ${type:GcpSecret;version_name:<secret version>}}, for example:
 *
 * <pre>{@code
 * String tokenVersion = "projects/my-project/secrets/catalog-token/versions/latest";
 * String s3KeyVersion = "projects/my-project/secrets/s3-key/versions/1";
 * Map<String, Object> config = Map.of(
 *         "table", "db.table1",
 *         "catalog_name", "my_catalog",
 *         "catalog_properties", Map.of(
 *                 "type", "rest",
 *                 "uri", "https://catalog.example.com",
 *                 "token", "${type:GcpSecret;version_name:" + tokenVersion + "}"),
 *         "config_properties", Map.of(
 *                 "fs.s3a.secret.key", "${type:GcpSecret;version_name:" + s3KeyVersion + "}"));
 *
 * pipeline.apply(Managed.read(ICEBERG).withConfig(config));
 * }</pre>
 *
 * <p>The same works for {@link IcebergCatalogConfig}, and for {@code ICEBERG_CDC}, {@code
 * ICEBERG_ADD_FILES}, YAML and Python. A placeholder can also be part of a value, e.g. {@code
 * "Bearer ${type:GcpSecret;...}"}. Only {@code ${...}} with a {@code type} parameter is a
 * placeholder: other values, such as Hadoop's {@code ${env.HOME}}, are left unchanged. See {@link
 * org.apache.beam.sdk.util.Secret#resolvePlaceholders(String)} for the syntax. The secret type must
 * be available on the classpath, e.g. {@code GcpSecret} is in {@code
 * beam-sdks-java-extensions-google-cloud-platform-core}.
 *
 * <p>When placeholders are resolved:
 *
 * <ul>
 *   <li>The pipeline only keeps the placeholders, never the secret values. Placeholders are
 *       resolved in memory only when a catalog, a table's {@code FileIO} or a Hadoop configuration
 *       is created.
 *   <li>That happens on workers, and also when the pipeline is constructed or expanded, e.g. to
 *       read the table's schema. Both the environment that submits or expands the pipeline (such as
 *       an expansion service) and the workers need access to the secrets.
 *   <li>Each secret is fetched once per JVM and then cached. A rotated secret is picked up when
 *       workers restart, so use a secret version that stays valid while the pipeline runs.
 *   <li>A malformed placeholder or an unknown secret type fails with an {@link
 *       IllegalArgumentException} when the catalog or configuration is created.
 * </ul>
 *
 * <h3>Beam Rows</h3>
 *
 * <p>Being a Managed transform, this IO exclusively writes and reads using Beam {@link Row}s.
 * Conversion takes place between Beam {@link Row}s and Iceberg {@link Record}s using helper methods
 * in {@link IcebergUtils}. Below is the mapping between Beam and Iceberg types:
 *
 * <table border="1" cellspacing="1">
 *   <tr>
 *     <td> <b>Beam {@link Schema.FieldType}</b> </td> <td> <b>Iceberg {@link Type}</b>
 *   </tr>
 *   <tr>
 *     <td> BYTES </td> <td> BINARY </td>
 *   </tr>
 *   <tr>
 *     <td> BOOLEAN </td> <td> BOOLEAN </td>
 *   </tr>
 *   <tr>
 *     <td> STRING </td> <td> STRING </td>
 *   </tr>
 *   <tr>
 *     <td> INT32 </td> <td> INTEGER </td>
 *   </tr>
 *   <tr>
 *     <td> INT64 </td> <td> LONG </td>
 *   </tr>
 *   <tr>
 *     <td> DECIMAL </td> <td> STRING </td>
 *   </tr>
 *   <tr>
 *     <td> FLOAT </td> <td> FLOAT </td>
 *   </tr>
 *   <tr>
 *     <td> DOUBLE </td> <td> DOUBLE </td>
 *   </tr>
 *   <tr>
 *     <td> SqlTypes.DATETIME </td> <td> TIMESTAMP </td>
 *   </tr>
 *   <tr>
 *     <td> DateTime.NANOS </td> <td> TIMESTAMP_NS </td>
 *   </tr>
 *   <tr>
 *     <td> Timestamp.MICROS </td> <td> TIMESTAMPTZ </td>
 *   </tr>
 *   <tr>
 *     <td> Timestamp.NANOS </td> <td> TIMESTAMPTZ_NS </td>
 *   </tr>
 *   <tr>
 *     <td> SqlTypes.DATE </td> <td> DATE </td>
 *   </tr>
 *   <tr>
 *     <td> SqlTypes.TIME </td> <td> TIME </td>
 *   </tr>
 *   <tr>
 *     <td> NullType </td> <td> UNKNOWN </td>
 *   </tr>
 *   <tr>
 *     <td> Geometry </td> <td> GEOMETRY </td>
 *   </tr>
 *   <tr>
 *     <td> Geography </td> <td> GEOGRAPHY </td>
 *   </tr>
 *   <tr>
 *     <td> ITERABLE </td> <td> LIST </td>
 *   </tr>
 *   <tr>
 *     <td> ARRAY </td> <td> LIST </td>
 *   </tr>
 *   <tr>
 *     <td> MAP </td> <td> MAP </td>
 *   </tr>
 *   <tr>
 *     <td> ROW </td> <td> STRUCT </td>
 *   </tr>
 * </table>
 *
 * <p><b>Note:</b> {@code SqlTypes}, {@code DateTime}, {@code Timestamp}, {@code NullType}, {@code
 * Geometry} and {@code Geography} are Beam logical types.
 *
 * <h3>Note on timestamps</h3>
 *
 * <p>An existing {@code timestamp} or {@code timestamptz} column takes these Beam types:
 *
 * <ul>
 *   <li>{@code DateTime}, using a {@link java.time.LocalDateTime}
 *   <li>{@code Timestamp}, using a {@link java.time.Instant}
 *   <li>{@code DATETIME}, using a {@link org.joda.time.DateTime}
 *   <li>{@code INT64}, using a {@link Long} of microseconds since the epoch
 *   <li>{@code STRING}, using an ISO timestamp such as {@code "2024-10-08T13:18:20.053+03:27"},
 *       without the offset for {@code timestamp}
 * </ul>
 *
 * <p>A value finer than microseconds is truncated.
 *
 * <p>Iceberg's {@code timestamp_ns} and {@code timestamptz_ns} take the same types except {@code
 * INT64}, and need {@code format-version} 3. Their valid range is between 1677-09-21 and
 * 2262-04-11.
 *
 * <p>When Beam creates the table, {@code DateTime} creates a {@code timestamp} column and {@code
 * Timestamp} creates a {@code timestamptz} column. A precision of 7 to 9 creates the nanos
 * equivalent instead ({@code timestamp_ns} and {@code timestamptz_ns}). {@code DATETIME} creates
 * {@code timestamptz}, and {@code STRING} and {@code INT64} create string and long columns.
 *
 * <p>For Iceberg reads, the connector will produce Beam {@code SqlTypes.DATETIME} types for
 * Iceberg's {@code timestamp}, {@code Timestamp.MICROS} for {@code timestamptz}, {@code
 * DateTime.NANOS} for {@code timestamp_ns} and {@code Timestamp.NANOS} for {@code timestamptz_ns}.
 * With {@code --updateCompatibilityVersion} below 2.76.0, {@code timestamptz} reads as {@code
 * DATETIME}.
 *
 * <p>Optional list elements and map values read as nullable Beam types. With {@code
 * --updateCompatibilityVersion} below 2.80.0 they read as non-nullable types, and a null element or
 * value fails the read.
 *
 * <h3>Note on geometry and geography</h3>
 *
 * <p>A geometry or geography value is a {@code byte[]} holding ISO well-known binary (WKB). Beam
 * doesn't check the validity of geo values.
 *
 * <p>The logical type takes a coordinate reference system (CRS) as an argument. {@code
 * Geometry.of("EPSG:3857")} creates a {@code geometry(EPSG:3857)} column, and reading that column
 * gives you the same type back. A geography also keeps the column's edge algorithm, so {@code
 * Geography.of("OGC:CRS84", Geography.EdgeAlgorithm.KARNEY)} creates a {@code geography(OGC:CRS84,
 * karney)} column. Geo columns need {@code format-version} 3+.
 *
 * <p>The append sink doesn't compare geo types. It writes each value's bytes into the column with
 * the same name, whatever that column's CRS or edge algorithm. A plain {@code BYTES} field works
 * too. The CDC sink does compare them, so it requires that the column CRS and edge algorithm match
 * exactly. For example, it won't write a geometry in {@code OGC:CRS84} into an {@code EPSG:4326}
 * column, or a {@code BYTES} field into a geo column. It also refuses a geo column as a primary key
 * or an equality column.
 *
 * <h2>Writing to Tables</h2>
 *
 * <h3>Creating Tables</h3>
 *
 * <p>If an Iceberg table does not exist at the time of writing, this connector will automatically
 * create one with the data's schema.
 *
 * <p>Note that this is a best-effort operation that depends on the {@link Catalog} implementation.
 * Some implementations may not support creating a table using the Iceberg API.
 *
 * <h3>Dynamic Destinations</h3>
 *
 * <p>Managed Iceberg supports writing to dynamic destinations. To do so, please provide an
 * identifier template for the <b>{@code table}</b> parameter. A template should have placeholders
 * represented as curly braces containing a record field name, e.g.: {@code
 * "my_namespace.my_{foo}_table"}.
 *
 * <p>The sink uses simple String interpolation to determine a record's table destination. The
 * placeholder is replaced with the record's field value. Nested fields can be specified using
 * dot-notation (e.g. {@code "{top.middle.nested}"}).
 *
 * <h4>Pre-filtering Options</h4>
 *
 * <p>Some use cases may benefit from filtering record fields right before the write operation. For
 * example, you may want to provide meta-data to guide records to the right destination, but not
 * necessarily write that meta-data to your table. Some light-weight filtering options are provided
 * to accommodate such cases, allowing you to control what actually gets written (see <b>{@code
 * drop}</b>, <b>{@code keep}</b>, <b>{@code only}</b>}).
 *
 * <p>Example write to dynamic destinations (pseudocode):
 *
 * <pre>{@code
 * Map<String, Object> config = Map.of(
 *         "table", "flights.{country}.{airport}",
 *         "catalog_properties", Map.of(...),
 *         "drop", ["country", "airport"]);
 *
 * JSON_ROWS = [
 *       // first record is written to table "flights.usa.RDU"
 *         "{\"country\": \"usa\"," +
 *          "\"airport\": \"RDU\"," +
 *          "\"flight_id\": \"AA356\"," +
 *          "\"destination\": \"SFO\"," +
 *          "\"meal\": \"chicken alfredo\"}",
 *       // second record is written to table "flights.qatar.HIA"
 *         "{\"country\": \"qatar\"," +
 *          "\"airport\": \"HIA\"," +
 *          "\"flight_id\": \"QR 875\"," +
 *          "\"destination\": \"DEL\"," +
 *          "\"meal\": \"shawarma\"}",
 *          ...
 *          ];
 *
 * // fields "country" and "airport" are dropped before
 * // records are written to tables
 * pipeline
 *     .apply(Create.of(JSON_ROWS))
 *     .apply(JsonToRow.withSchema(...))
 *     .apply(Managed.write(ICEBERG).withConfig(config));
 *
 * }</pre>
 *
 * <h3>Output Snapshots</h3>
 *
 * <p>When records are written and committed to a table, a snapshot is produced. A batch pipeline
 * will perform a single commit and create a single snapshot per table. A streaming pipeline will
 * produce a snapshot roughly according to the configured <b>{@code
 * triggering_frequency_seconds}</b>.
 *
 * <p>You can access these snapshots and perform downstream processing by fetching the <b>{@code
 * "snapshots"}</b> output PCollection:
 *
 * <pre>{@code
 * pipeline
 *     .apply(Create.of(BEAM_ROWS))
 *     .apply(Managed.write(ICEBERG).withConfig(config))
 *     .get("snapshots")
 *     .apply(ParDo.of(new DoFn<Row, T> {...});
 * }</pre>
 *
 * Each Snapshot is represented as a Beam Row, with the following Schema:
 *
 * <table border="1" cellspacing="1">
 *   <tr>
 *     <td> <b>Field</b> </td> <td> <b>Type</b> </td> <td> <b>Description</b> </td>
 *   </tr>
 *   <tr>
 *     <td> {@code table} </td> <td> {@code str} </td> <td> Table identifier. </td>
 *   </tr>
 *   <tr>
 *     <td> {@code manifest_list_location} </td> <td> {@code str} </td> <td> Location of the snapshot's manifest list. </td>
 *   </tr>
 *   <tr>
 *     <td> {@code operation} </td> <td> {@code str} </td> <td> Name of the operation that produced the snapshot. </td>
 *   </tr>
 * <tr>
 *     <td> {@code parent_id} </td> <td> {@code long} </td> <td> The snapshot's parent ID. </td>
 *   </tr>
 *   <tr>
 *     <td> {@code schema_id} </td> <td> {@code int} </td> <td> The id of the schema used when the snapshot was created. </td>
 *   </tr>
 * <tr>
 *     <td> {@code summary} </td> <td> {@code map<str, str>} </td> <td> A string map of summary data. </td>
 *   </tr>
 *   <tr>
 *     <td> {@code timestamp_millis} </td> <td> {@code long} </td> <td> The snapshot's timestamp in milliseconds. </td>
 *   </tr>
 * </table>
 *
 * <br>
 * <br>
 *
 * <h2>Reading from Tables</h2>
 *
 * With the following configuration,
 *
 * <pre>{@code
 * Map<String, Object> config = Map.of(
 *         "table", table,
 *         "catalog_name", name,
 *         "catalog_properties", Map.of(...),
 *         "config_properties", Map.of(...));
 * }</pre>
 *
 * Example of a simple batch read:
 *
 * <pre>{@code
 * PCollection<Row> rows = pipeline
 *     .apply(Managed.read(ICEBERG).withConfig(config))
 *     .getSinglePCollection();
 * }</pre>
 *
 * Example of a simple CDC streaming read:
 *
 * <pre>{@code
 * PCollection<Row> rows = pipeline
 *     .apply(Managed.read(ICEBERG_CDC).withConfig(config))
 *     .getSinglePCollection();
 * }</pre>
 *
 * <p><b>Note</b>: This reads <b>append-only</b> snapshots. Full CDC is not supported yet.
 *
 * <p>The CDC <b>streaming</b> source (enabled with {@code streaming=true}) continuously polls the
 * table for new snapshots, with a default interval of 60 seconds. This can be overridden with
 * <b>{@code poll_interval_seconds}</b>:
 *
 * <pre>{@code
 * config.put("streaming", true);
 * config.put("poll_interval_seconds", 10);
 * }</pre>
 *
 * <h3>Choosing a Starting Point (ICEBERG_CDC only)</h3>
 *
 * By default, a batch read will start reading from the earliest (oldest) table snapshot. A
 * streaming read will start reading from the latest (most recent) snapshot. This behavior can be
 * overridden in a few <b>mutually exclusive</b> ways:
 *
 * <ul>
 *   <li>Manually setting a starting strategy with <b>{@code starting_strategy}</b> to be {@code
 *       "earliest"} or {@code "latest"}.
 *   <li>Setting a starting snapshot id with <b>{@code from_snapshot}</b>.
 *   <li>Setting a starting timestamp (milliseconds) with <b>{@code from_timestamp}</b>.
 * </ul>
 *
 * <p>For example:
 *
 * <pre>{@code
 * Map<String, Object> config = Map.of(
 *         "table", table,
 *         "catalog_name", name,
 *         "catalog_properties", Map.of(...),
 *         "config_properties", Map.of(...),
 *         "streaming", true,
 *         "from_snapshot", 123456789L);
 *
 * PCollection<Row> = pipeline
 *     .apply(Managed.read(ICEBERG_CDC).withConfig(config))
 *     .getSinglePCollection();
 * }</pre>
 *
 * <h3>Choosing an End Point (ICEBERG_CDC only)</h3>
 *
 * By default, a batch read will go up until the most recent table snapshot. A streaming read will
 * continue monitoring the table for new snapshots forever. This can be overridden with one of the
 * following options:
 *
 * <ul>
 *   <li>Setting an ending snapshot id with <b>{@code to_snapshot}</b>.
 *   <li>Setting an ending timestamp (milliseconds) with <b>{@code to_timestamp}</b>.
 * </ul>
 *
 * <p>For example:
 *
 * <pre>{@code
 * Map<String, Object> config = Map.of(
 *         "table", table,
 *         "catalog_name", name,
 *         "catalog_properties", Map.of(...),
 *         "config_properties", Map.of(...),
 *         "from_snapshot", 123456789L,
 *         "to_timestamp", 987654321L);
 *
 * PCollection<Row> = pipeline
 *     .apply(Managed.read(ICEBERG_CDC).withConfig(config))
 *     .getSinglePCollection();
 * }</pre>
 *
 * <b>Note</b>: If <b>{@code streaming=true}</b> and an end point is set, the pipeline will run in
 * streaming mode and shut down automatically after processing the final snapshot.
 */
@Internal
public class IcebergIO {

  public static WriteRows writeRows(IcebergCatalogConfig catalog) {
    return new AutoValue_IcebergIO_WriteRows.Builder()
        .setCatalogConfig(catalog)
        .setDistributionMode(DistributionMode.NONE)
        .setAutoSharding(false)
        .setUseSideInputTableCache(false)
        .build();
  }

  /**
   * Returns a {@link WriteCdcRows} transform: the CDC sink, applying inserts/updates/deletes from a
   * {@code PCollection<Row>} of change records (each carrying a {@link
   * org.apache.beam.sdk.values.ValueKind}) to one or more Iceberg V2+ tables via equality deletes;
   * superseded rows are never written.
   *
   * <pre>{@code
   * input.apply(IcebergIO.writeCdcRows(catalogConfig)
   *     .to(tableId)
   *     .withSequenceNumberColumn("seq")
   *     .withTriggeringFrequency(Duration.standardMinutes(1)));
   * }</pre>
   */
  public static WriteCdcRows writeCdcRows(IcebergCatalogConfig catalog) {
    return WriteCdcRows.of(catalog);
  }

  @AutoValue
  public abstract static class WriteRows extends PTransform<PCollection<Row>, IcebergWriteResult> {

    abstract IcebergCatalogConfig getCatalogConfig();

    abstract @Nullable TableIdentifier getTableIdentifier();

    abstract @Nullable DynamicDestinations getDynamicDestinations();

    abstract @Nullable Duration getTriggeringFrequency();

    abstract @Nullable String getOverwriteFilter();

    abstract @Nullable Long getValidateFromSnapshot();

    abstract @Nullable Integer getDirectWriteByteLimit();

    abstract DistributionMode getDistributionMode();

    abstract boolean getAutoSharding();

    abstract @Nullable Map<String, String> getWriteProperties();

    abstract @Nullable List<String> getPartitionFields();

    abstract @Nullable List<String> getSortFields();

    abstract boolean getUseSideInputTableCache();

    abstract @Nullable Integer getMaximumTableCacheSize();

    abstract @Nullable Duration getTableCacheRefreshInterval();

    abstract @Nullable Integer getTableCachePollingBuckets();

    abstract Builder toBuilder();

    @AutoValue.Builder
    abstract static class Builder {
      abstract Builder setCatalogConfig(IcebergCatalogConfig config);

      abstract Builder setTableIdentifier(TableIdentifier identifier);

      abstract Builder setDynamicDestinations(DynamicDestinations destinations);

      abstract Builder setTriggeringFrequency(Duration triggeringFrequency);

      abstract Builder setOverwriteFilter(String filter);

      abstract Builder setValidateFromSnapshot(Long fromSnapshotId);

      abstract Builder setDirectWriteByteLimit(Integer directWriteByteLimit);

      abstract Builder setDistributionMode(DistributionMode mode);

      abstract Builder setAutoSharding(boolean autoSharding);

      abstract Builder setWriteProperties(Map<String, String> writeProperties);

      abstract Builder setPartitionFields(List<String> partitionFields);

      abstract Builder setSortFields(List<String> sortFields);

      abstract Builder setUseSideInputTableCache(boolean useSideInputTableCache);

      abstract Builder setMaximumTableCacheSize(@Nullable Integer maximumTableCacheSize);

      abstract Builder setTableCacheRefreshInterval(@Nullable Duration refreshInterval);

      abstract Builder setTableCachePollingBuckets(@Nullable Integer pollingBuckets);

      abstract WriteRows build();
    }

    public WriteRows to(TableIdentifier identifier) {
      return toBuilder().setTableIdentifier(identifier).build();
    }

    public WriteRows to(DynamicDestinations destinations) {
      return toBuilder().setDynamicDestinations(destinations).build();
    }

    /**
     * Sets the frequency at which data is written to files and a new {@link
     * org.apache.iceberg.Snapshot} is produced.
     *
     * <p>Roughly every triggeringFrequency duration, records are written to data files and appended
     * to the respective table. Each append operation creates a new table snapshot.
     *
     * <p>Generally speaking, increasing this duration will result in fewer, larger data files and
     * fewer snapshots.
     *
     * <p>This is only applicable when writing an unbounded {@link PCollection} (i.e. a streaming
     * pipeline).
     */
    public WriteRows withTriggeringFrequency(Duration triggeringFrequency) {
      return toBuilder().setTriggeringFrequency(triggeringFrequency).build();
    }

    /**
     * Atomically replaces files matching a SQL row filter in a single existing table instead of
     * appending. Optionally set {@link #withValidateFromSnapshot(long)} to enable conflict
     * validation.
     *
     * <p>Overwrite operations are only supported for bounded input in {@link GlobalWindows}. Late
     * elements, custom triggers, and dynamic destinations are not allowed.
     *
     * <p>Empty {@link org.apache.beam.sdk.values.PCollection}s are supported: matching files will
     * be deleted without adding replacements.
     *
     * <p>The resulting snapshot is available through the usual {@link IcebergWriteResult} output.
     *
     * <p>This is a file-level overwrite, not a row-level update: every removed file must match the
     * filter completely, and all added files must contain only matching rows. If a file only
     * partially matches, or Iceberg cannot prove containment from its metadata, the commit fails
     * rather than removing unrelated rows or adding rows outside the filter. All replacement files
     * must use the same partition specification; mixed-spec additions fail before committing.
     *
     * <p>Without a validation snapshot (set via {@link #withValidateFromSnapshot(long)}), the
     * overwrite logs a warning and does not check for concurrent conflicting changes; intervening
     * changes within the filter may be replaced. With a validation snapshot, Iceberg's serializable
     * conflict checks reject conflicting data additions and deletions within the filter since that
     * baseline; however, disjoint concurrent writes may still commit.
     *
     * <p>Each independent run requires a freshly expanded pipeline graph. The operation UUID is
     * embedded during graph expansion, so reusing a graph with repeated {@code Pipeline.run()}
     * calls or Classic Dataflow templates is unsupported.
     *
     * <p>Operational note: the Iceberg connector records an operation ID in the summary of each
     * committed snapshot so retries can recognize completed overwrites. To preserve this recovery
     * behavior, configure snapshot-expiration maintenance to retain these snapshots and contiguous
     * history back to them throughout the pipeline's execution and retry window. A history gap that
     * hides a retained marker causes failure rather than risking replacement of later writes. If a
     * committed snapshot expires before a retry, an overwrite without a validation baseline may be
     * applied again.
     *
     * @param filter nonblank SQL predicate selecting the replacement scope, e.g. {@code event_date
     *     = DATE '2026-12-11'}
     */
    public WriteRows overwriteByFilter(String filter) {
      Preconditions.checkArgument(
          filter != null && !filter.trim().isEmpty(),
          "Overwrite filter must not be null or blank.");
      return toBuilder().setOverwriteFilter(filter).build();
    }

    /**
     * Sets the caller-supplied conflict-validation baseline for {@link #overwriteByFilter(String)}.
     * The snapshot must exist in the destination table's history.
     *
     * <p>This baseline is optional and is never inferred or reset by workers. If left unset, the
     * overwrite logs a warning and skips concurrent-change validation, so intervening changes
     * within the overwrite filter may be replaced. Capture it before computing replacement data,
     * especially before reading the destination table. It selects the starting point for conflict
     * validation, not a snapshot to read or restore. Reuse it on retries and restarts; choosing a
     * newer snapshot deliberately changes which concurrent writes are protected against. This
     * option cannot be used without an overwrite filter.
     *
     * @param fromSnapshotId positive ID of the snapshot captured before computing replacement data
     */
    public WriteRows withValidateFromSnapshot(long fromSnapshotId) {
      Preconditions.checkArgument(
          fromSnapshotId > 0, "Validation snapshot ID must be greater than 0.");
      return toBuilder().setValidateFromSnapshot(fromSnapshotId).build();
    }

    public WriteRows withDirectWriteByteLimit(Integer directWriteByteLimit) {
      return toBuilder().setDirectWriteByteLimit(directWriteByteLimit).build();
    }

    /**
     * Defines distribution of write data. Supported distributions:
     *
     * <ol>
     *   <li>{@link DistributionMode#NONE}: don't shuffle rows (default)
     *   <li>{@link DistributionMode#HASH}: shuffle rows by partition key before writing data
     * </ol>
     *
     * {@link DistributionMode#RANGE} is not supported yet
     */
    public WriteRows withDistributionMode(DistributionMode mode) {
      return toBuilder().setDistributionMode(mode).build();
    }

    public WriteRows withAutosharding() {
      return toBuilder().setAutoSharding(true).build();
    }

    /**
     * Defines properties to be passed to the Iceberg writer itself. Note that these properties are
     * execution-scoped, meaning that they are applied to a preexisting table and will not mutate
     * any table-level properties.
     *
     * <p>To set table-level properties that will be applied to dynamically created tables, use the
     * managed Iceberg transform instead, setting the `table_properties` config property.
     *
     * <p>See: https://iceberg.apache.org/docs/latest/configuration/#write-properties
     */
    public WriteRows withWriteProperties(Map<String, String> writeProperties) {
      return toBuilder().setWriteProperties(writeProperties).build();
    }

    /**
     * Defines the desired Partition Spec to be applied when the Iceberg table must be dynamically
     * created, e.g. `bucket(id_field, 32)` or `day(timestamp_field)`
     *
     * <p>See: https://iceberg.apache.org/spec/#partitioning
     */
    public WriteRows withPartitionFields(List<String> partitionFields) {
      return toBuilder().setPartitionFields(partitionFields).build();
    }

    /**
     * Defines the desired Sort Order to be applied when the Iceberg table must be dynamically
     * created, e.g. `int_field desc` or `bucket(modulo_5, 4) asc nulls last`
     *
     * <p>See: https://iceberg.apache.org/spec/#sorting
     */
    public WriteRows withSortOrder(List<String> sortFields) {
      return toBuilder().setSortFields(sortFields).build();
    }

    /**
     * Enables expirable side-input caching of Iceberg table metadata across workers.
     *
     * <p>When enabled, a driver transform periodically polls the Iceberg catalog and broadcasts
     * lightweight table specifications as a side input. Workers construct in-memory {@link Table}
     * representations without issuing remote catalog RPCs, drastically reducing catalog load.
     */
    public WriteRows withSideInputTableCache() {
      return toBuilder().setUseSideInputTableCache(true).build();
    }

    /**
     * Sets the maximum number of distinct table metadata specifications to broadcast in the
     * side-input cache. Any tables exceeding this limit fall back to worker-local catalog loading.
     *
     * <p><b>Note:</b> This option is only supported for bounded (batch) pipelines. Calling this on
     * an unbounded streaming pipeline will throw an exception at pipeline construction.
     */
    public WriteRows withMaximumTableCacheSize(int maximumTableCacheSize) {
      Preconditions.checkArgument(
          maximumTableCacheSize > 0, "maximumTableCacheSize must be greater than 0");
      return toBuilder().setMaximumTableCacheSize(maximumTableCacheSize).build();
    }

    /**
     * Sets the interval at which table metadata is refreshed from the Iceberg catalog.
     *
     * <p>Applicable for unbounded streaming pipelines. Defaults to 5 minutes.
     */
    public WriteRows withTableCacheRefreshInterval(Duration refreshInterval) {
      Preconditions.checkNotNull(refreshInterval, "refreshInterval must not be null");
      Preconditions.checkArgument(
          refreshInterval.isLongerThan(Duration.ZERO), "refreshInterval must be greater than 0");
      return toBuilder().setTableCacheRefreshInterval(refreshInterval).build();
    }

    /**
     * Sets the number of parallel buckets/workers used to query the Iceberg catalog during
     * refreshes. Defaults to 1 to serialize catalog queries and protect catalogs from connection
     * spikes.
     */
    public WriteRows withTableCachePollingBuckets(int pollingBuckets) {
      Preconditions.checkArgument(
          pollingBuckets > 0, "tableCachePollingBuckets must be greater than 0");
      return toBuilder().setTableCachePollingBuckets(pollingBuckets).build();
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      builder.addIfNotNull(
          DisplayData.item("overwriteFilter", getOverwriteFilter()).withLabel("Overwrite Filter"));
      builder.addIfNotNull(
          DisplayData.item("validateFromSnapshot", getValidateFromSnapshot())
              .withLabel("Validation Snapshot ID"));
      builder.add(
          DisplayData.item("useSideInputTableCache", getUseSideInputTableCache())
              .withLabel("Using Side-Input Table Cache"));
      builder.addIfNotNull(
          DisplayData.item("maximumTableCacheSize", getMaximumTableCacheSize())
              .withLabel("Maximum Cache Size"));
      builder.addIfNotNull(
          DisplayData.item("tableCacheRefreshInterval", getTableCacheRefreshInterval())
              .withLabel("Table Refresh Interval"));
      builder.addIfNotNull(
          DisplayData.item("tableCachePollingBuckets", getTableCachePollingBuckets())
              .withLabel("Catalog Polling Buckets"));
    }

    @Override
    public IcebergWriteResult expand(PCollection<Row> input) {
      List<?> allToArgs = Arrays.asList(getTableIdentifier(), getDynamicDestinations());
      Preconditions.checkArgument(
          1 == allToArgs.stream().filter(Predicates.notNull()).count(),
          "Must set exactly one of table identifier or dynamic destinations object.");

      Preconditions.checkArgument(
          getValidateFromSnapshot() == null || getOverwriteFilter() != null,
          "withValidateFromSnapshot() requires overwriteByFilter().");
      PTransform<PCollection<FileWriteResult>, PCollection<KV<String, SnapshotInfo>>> committer;
      if (getOverwriteFilter() != null) {
        Preconditions.checkArgument(
            getTableIdentifier() != null,
            "Overwrite requires a static table identifier; dynamic destinations are not"
                + " supported.");
        Preconditions.checkArgument(
            !IcebergUtils.isUnbounded(input), "Overwrite requires bounded input.");
        Preconditions.checkArgument(
            input.getWindowingStrategy().getWindowFn() instanceof GlobalWindows,
            "Overwrite requires GlobalWindows.");
        Preconditions.checkArgument(
            input.getWindowingStrategy().getTrigger() instanceof DefaultTrigger,
            "Overwrite requires DefaultTrigger.");
        Preconditions.checkArgument(
            input.getWindowingStrategy().getAllowedLateness().equals(Duration.ZERO),
            "Overwrite requires zero allowed lateness.");
        Preconditions.checkArgument(
            getTriggeringFrequency() == null, "Overwrite does not support a triggering frequency.");
        Preconditions.checkArgument(
            getPartitionFields() == null,
            "Overwrite does not support partition fields for table creation.");
        Preconditions.checkArgument(
            getSortFields() == null, "Overwrite does not support sort fields for table creation.");
        Preconditions.checkArgument(
            getDirectWriteByteLimit() == null,
            "Overwrite does not support a direct write byte limit.");
        Preconditions.checkArgument(
            getTableCacheRefreshInterval() == null,
            "Overwrite does not support a table cache refresh interval.");
        String operationId = UUID.randomUUID().toString();
        String filter = Preconditions.checkNotNull(getOverwriteFilter());
        // Block overwrite operation until filter syntax has been validated
        PCollection<String> validatedTarget =
            input
                .getPipeline()
                .apply(
                    "Seed overwrite filter validation",
                    Create.of(
                        IcebergUtils.tableIdentifierToString(
                            Preconditions.checkNotNull(getTableIdentifier()))))
                .apply(
                    "Validate overwrite filter",
                    ParDo.of(
                        new OverwriteFilesToTable.ValidateFilter(
                            getCatalogConfig(), filter, getValidateFromSnapshot(), operationId)));
        input =
            input
                .apply("Wait for overwrite filter validation", Wait.on(validatedTarget))
                .setRowSchema(input.getSchema());
        committer =
            new OverwriteFilesToTable(
                getCatalogConfig(),
                validatedTarget,
                filter,
                getValidateFromSnapshot(),
                operationId);
      } else {
        committer = new AppendFilesToTables(getCatalogConfig(), UUID.randomUUID().toString());
      }

      DynamicDestinations destinations = getDynamicDestinations();
      if (destinations == null) {
        destinations =
            DynamicDestinations.singleTable(
                Preconditions.checkNotNull(getTableIdentifier()),
                input.getSchema(),
                getPartitionFields(),
                getSortFields());
      }

      if (getOverwriteFilter() != null) {
        destinations = DynamicDestinations.existingDestination(destinations);
      }

      // Assign destinations before re-windowing to global in WriteToDestinations because
      // user's dynamic destination may depend on windowing properties
      if (IcebergUtils.validDirectWriteLimit(getDirectWriteByteLimit())) {
        Preconditions.checkArgument(
            IcebergUtils.isUnbounded(input),
            "Must only provide direct write limit for unbounded pipelines.");
      }

      boolean hasSideInputOptions =
          getMaximumTableCacheSize() != null
              || getTableCacheRefreshInterval() != null
              || getTableCachePollingBuckets() != null;
      Preconditions.checkArgument(
          getUseSideInputTableCache() || !hasSideInputOptions,
          "Cannot specify side-input cache sub-options (maximumTableCacheSize,"
              + " tableCacheRefreshInterval, tableCachePollingBuckets) without enabling side-input"
              + " table cache via withSideInputTableCache().");

      PCollectionView<Map<String, SerializableTableSpec>> metadataView = null;
      if (getUseSideInputTableCache()) {
        TableMetadataDriver.Builder driverBuilder =
            TableMetadataDriver.builder()
                .setCatalogConfig(getCatalogConfig())
                .setDynamicDestinations(destinations);

        if (getMaximumTableCacheSize() != null) {
          driverBuilder.setMaximumCacheSize(getMaximumTableCacheSize());
        }
        if (getTableCacheRefreshInterval() != null) {
          driverBuilder.setRefreshInterval(getTableCacheRefreshInterval());
        }
        if (getTableCachePollingBuckets() != null) {
          driverBuilder.setPollingBuckets(getTableCachePollingBuckets());
        }

        metadataView = input.apply("GenerateTableMetadataView", driverBuilder.build().asView());
      }

      switch (getDistributionMode()) {
        case NONE:
          Preconditions.checkArgument(
              !getAutoSharding(),
              "Autosharding option is only available with " + "'hash' distribution mode.");
          return input
              .apply("Assign Table Destinations", new AssignDestinations(destinations))
              .apply(
                  "Write Rows to Destinations",
                  new WriteToDestinations(
                      getCatalogConfig(),
                      destinations,
                      getTriggeringFrequency(),
                      getDirectWriteByteLimit(),
                      getWriteProperties(),
                      metadataView,
                      committer));
        case HASH:
          return input
              .apply(
                  "AssignDestinationAndPartition",
                  new AssignDestinationsAndPartitions(
                      destinations, getCatalogConfig(), metadataView))
              .apply(
                  "Write Rows to Partitions",
                  new WriteToPartitions(
                      getCatalogConfig(),
                      destinations,
                      getTriggeringFrequency(),
                      getAutoSharding(),
                      getWriteProperties(),
                      metadataView,
                      committer));
        default:
          throw new UnsupportedOperationException(
              "Unsupported distribution mode: " + getDistributionMode());
      }
    }
  }

  public static ReadRows readRows(IcebergCatalogConfig catalogConfig) {
    return new AutoValue_IcebergIO_ReadRows.Builder()
        .setCatalogConfig(catalogConfig)
        .setUseCdc(false)
        .setMetadataColumns(ImmutableList.of())
        .build();
  }

  @AutoValue
  public abstract static class ReadRows extends PTransform<PBegin, PCollection<Row>> {
    public enum StartingStrategy {
      EARLIEST,
      LATEST
    }

    abstract IcebergCatalogConfig getCatalogConfig();

    abstract @Nullable TableIdentifier getTableIdentifier();

    abstract boolean getUseCdc();

    abstract @Nullable Long getFromSnapshot();

    abstract @Nullable Long getToSnapshot();

    abstract @Nullable Long getFromTimestamp();

    abstract @Nullable Long getToTimestamp();

    abstract @Nullable StartingStrategy getStartingStrategy();

    abstract @Nullable Boolean getStreaming();

    abstract @Nullable Duration getPollInterval();

    abstract @Nullable List<String> getKeep();

    abstract @Nullable List<String> getDrop();

    abstract @Nullable String getFilter();

    abstract @Nullable String getWatermarkColumn();

    abstract @Nullable String getWatermarkColumnTimeUnit();

    abstract List<String> getMetadataColumns();

    abstract Builder toBuilder();

    @AutoValue.Builder
    abstract static class Builder {
      abstract Builder setCatalogConfig(IcebergCatalogConfig config);

      abstract Builder setTableIdentifier(TableIdentifier identifier);

      abstract Builder setUseCdc(boolean useCdc);

      abstract Builder setFromSnapshot(@Nullable Long fromSnapshot);

      abstract Builder setToSnapshot(@Nullable Long toSnapshot);

      abstract Builder setFromTimestamp(@Nullable Long fromTimestamp);

      abstract Builder setToTimestamp(@Nullable Long toTimestamp);

      abstract Builder setStartingStrategy(@Nullable StartingStrategy strategy);

      abstract Builder setStreaming(@Nullable Boolean streaming);

      abstract Builder setPollInterval(@Nullable Duration triggeringFrequency);

      abstract Builder setKeep(@Nullable List<String> fields);

      abstract Builder setDrop(@Nullable List<String> fields);

      abstract Builder setFilter(@Nullable String filter);

      abstract Builder setWatermarkColumn(@Nullable String watermarkColumn);

      abstract Builder setWatermarkColumnTimeUnit(@Nullable String timeUnit);

      abstract Builder setMetadataColumns(List<String> metadataColumns);

      abstract ReadRows build();
    }

    public ReadRows withCdc() {
      return toBuilder().setUseCdc(true).build();
    }

    public ReadRows from(TableIdentifier tableIdentifier) {
      return toBuilder().setTableIdentifier(tableIdentifier).build();
    }

    public ReadRows fromSnapshot(@Nullable Long fromSnapshot) {
      return toBuilder().setFromSnapshot(fromSnapshot).build();
    }

    public ReadRows toSnapshot(@Nullable Long toSnapshot) {
      return toBuilder().setToSnapshot(toSnapshot).build();
    }

    public ReadRows fromTimestamp(@Nullable Long fromTimestamp) {
      return toBuilder().setFromTimestamp(fromTimestamp).build();
    }

    public ReadRows toTimestamp(@Nullable Long toTimestamp) {
      return toBuilder().setToTimestamp(toTimestamp).build();
    }

    public ReadRows withPollInterval(Duration pollInterval) {
      return toBuilder().setPollInterval(pollInterval).build();
    }

    public ReadRows streaming(@Nullable Boolean streaming) {
      return toBuilder().setStreaming(streaming).build();
    }

    public ReadRows withStartingStrategy(@Nullable StartingStrategy strategy) {
      return toBuilder().setStartingStrategy(strategy).build();
    }

    public ReadRows keeping(@Nullable List<String> keep) {
      return toBuilder().setKeep(keep).build();
    }

    public ReadRows dropping(@Nullable List<String> drop) {
      return toBuilder().setDrop(drop).build();
    }

    public ReadRows withFilter(@Nullable String filter) {
      return toBuilder().setFilter(filter).build();
    }

    public ReadRows withWatermarkColumn(@Nullable String watermarkColumn) {
      return toBuilder().setWatermarkColumn(watermarkColumn).build();
    }

    public ReadRows withWatermarkColumnTimeUnit(@Nullable String timeUnit) {
      return toBuilder().setWatermarkColumnTimeUnit(timeUnit).build();
    }

    /**
     * Appends top-level metadata columns to CDC output rows.
     *
     * <p>Supported values are {@code _change_type}, {@code _commit_snapshot_id}, {@code
     * _commit_snapshot_sequence_number}, {@code _row_id}, and {@code
     * _last_updated_sequence_number}. The row metadata columns are read from Iceberg data files and
     * require a row-lineage table. The changelog metadata columns come from the emitted change kind
     * and snapshot context and are appended when final Beam rows are emitted.
     *
     * <p>This option is only valid {@link #withCdc()}.
     */
    public ReadRows withMetadataColumns(@Nullable List<String> metadataColumns) {
      return toBuilder()
          .setMetadataColumns(metadataColumns == null ? ImmutableList.of() : metadataColumns)
          .build();
    }

    @Override
    public PCollection<Row> expand(PBegin input) {
      TableIdentifier tableId =
          checkStateNotNull(getTableIdentifier(), "Must set a table to read from.");

      Table table = TableCache.get(getCatalogConfig(), tableId);

      @Nullable String updateCompatibilityVersion =
          input
              .getPipeline()
              .getOptions()
              .as(StreamingOptions.class)
              .getUpdateCompatibilityVersion();

      IcebergScanConfig scanConfig =
          IcebergScanConfig.builder()
              .setCatalogConfig(getCatalogConfig())
              .setScanType(IcebergScanConfig.ScanType.TABLE)
              .setTableIdentifier(tableId)
              .setSchema(
                  IcebergUtils.icebergSchemaToBeamSchema(
                      table.schema(), updateCompatibilityVersion))
              .setUpdateCompatibilityVersion(updateCompatibilityVersion)
              .setFromSnapshotInclusive(getFromSnapshot())
              .setToSnapshot(getToSnapshot())
              .setFromTimestamp(getFromTimestamp())
              .setToTimestamp(getToTimestamp())
              .setStartingStrategy(getStartingStrategy())
              .setStreaming(getStreaming())
              .setPollInterval(getPollInterval())
              .setUseCdc(getUseCdc())
              .setKeepFields(getKeep())
              .setDropFields(getDrop())
              .setFilterString(getFilter())
              .setWatermarkColumn(getWatermarkColumn())
              .setWatermarkColumnTimeUnit(getWatermarkColumnTimeUnit())
              .setMetadataColumns(getMetadataColumns())
              .build();
      scanConfig.validate(table);

      PTransform<PBegin, PCollection<Row>> source =
          getUseCdc()
              ? new IncrementalChangelogSource(scanConfig)
              : Read.from(new ScanSource(scanConfig));

      return input.apply(source);
    }
  }
}
