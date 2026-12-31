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
package org.apache.beam.io.debezium;

import com.google.common.collect.ImmutableSet;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import io.debezium.schema.SchemaFactory;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.gson.Gson;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.gson.GsonBuilder;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.gson.JsonElement;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.gson.JsonObject;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.gson.annotations.SerializedName;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * This class can be used as a mapper for each {@link SourceRecord} retrieved.
 *
 * <h3>What it does</h3>
 *
 * <p>It maps any SourceRecord retrieved from any supported {@link io.debezium.connector} to JSON
 *
 * <h3>How it works</h3>
 *
 * <p>It will extract valuable fields from any given SourceRecord:
 *
 * <ul>
 *   <li>before - {@link #loadBefore}
 *   <li>after - {@link #loadAfter}
 *   <li>metadata - {@link #loadMetadata}
 *       <ul>
 *         <li>connector - Connector used
 *         <li>version - Connector version
 *         <li>name - Connector name
 *         <li>database - Database name
 *         <li>schema - Database Schema (for MySQL, the binlog file name)
 *         <li>table - Table name
 *       </ul>
 *   <li>transaction - {@link #loadTransaction}: the Debezium {@code transaction} block of the
 *       change event ({@code id}, {@code total_order} and {@code data_collection_order}). The key
 *       is absent unless the connector has {@code provide.transaction.metadata=true}
 * </ul>
 *
 * <h3>Full metadata</h3>
 *
 * <p>When constructed with {@code fullMetadata = true} (see {@link
 * SourceRecordJsonMapper#SourceRecordJsonMapper(boolean)} and {@link
 * DebeziumIO.Read#withFullMetadata(boolean)}), extra keys are appended to {@code metadata} after
 * {@code table}:
 *
 * <ul>
 *   <li>op - The Debezium operation ({@code c}, {@code u}, {@code d}, {@code r}, {@code t}), if the
 *       record envelope has an {@code op} field
 *   <li>Every other field of the Debezium {@code source} block, in schema order, that is not
 *       already represented above (for example {@code ts_ms}, {@code snapshot}, MySQL {@code file},
 *       {@code pos}, {@code row}, or PostgreSQL {@code lsn}, {@code txId})
 * </ul>
 *
 * <p>By default ({@code fullMetadata = false}) the output only contains the six keys above.
 *
 * <h3>Transaction metadata</h3>
 *
 * <p>When the connector has {@code provide.transaction.metadata=true}, Debezium also emits a {@code
 * BEGIN} and an {@code END} event around the change events of each transaction. These have no
 * {@code source}, {@code before} or {@code after}, so they are mapped to their own payload instead
 * ({@link #loadTransactionEvent}): {@code status}, {@code id}, {@code ts_ms}, {@code event_count}
 * and {@code data_collections}.
 *
 * <h3>Schema change events</h3>
 *
 * <p>The MySQL, Oracle, SQL Server and Db2 connectors emit schema change events, unless the
 * connector has {@code include.schema.changes=false} (Debezium defaults it to true). MySQL and
 * Oracle emit one for each DDL statement they capture. SQL Server and Db2 only emit a {@code
 * CREATE} or {@code ALTER} when a table's CDC capture instance is added or replaced, and never a
 * {@code DROP}. These events are also emitted during the initial snapshot: for MySQL, a {@code DROP
 * TABLE IF EXISTS} and a {@code CREATE TABLE} for each table, plus database level statements with
 * an empty {@code tableChanges}. By default that is every table, captured or not; with {@code
 * schema.history.internal.store.only.captured.tables.ddl=true}, only the captured ones. With full
 * metadata, the {@code snapshot} field of {@code metadata} tells them apart from live schema
 * changes.
 *
 * <p>By default, they are mapped like a data change event, with {@code metadata} and a null {@code
 * before} and {@code after}. When constructed with {@code schemaChangeEvents = true} (see {@link
 * SourceRecordJsonMapper#SourceRecordJsonMapper(boolean, boolean)} and {@link
 * DebeziumIO.Read#withSchemaChangeEvents(boolean)}), they keep {@code metadata}, {@code before} and
 * {@code after} (so full metadata still applies) and gain the schema change payload ({@link
 * #loadSchemaChangeEvent}): {@code databaseName}, {@code schemaName}, {@code ddl}, {@code ts_ms}
 * and {@code tableChanges}, which lists each changed table and its columns. For a {@code DROP}, the
 * entry's {@code table} is null and only its {@code type} and {@code id} are set. The SQL Server
 * and Db2 connectors don't capture the DDL statement, so for them {@code ddl} is null for snapshot
 * events and the literal {@code "N/A"} for live changes, and {@code tableChanges} describes the
 * change.
 *
 * <h3>Heartbeat events</h3>
 *
 * <p>When the connector has {@code heartbeat.interval.ms} greater than 0 (Debezium defaults it to
 * 0), Debezium also emits heartbeat events. These have no {@code source}, {@code before} or {@code
 * after}, so by default mapping one fails with an {@link IllegalArgumentException}. When
 * constructed with {@code heartbeatEvents = true} (see {@link
 * SourceRecordJsonMapper#SourceRecordJsonMapper(boolean, boolean, boolean)} and {@link
 * DebeziumIO.Read#withHeartbeatEvents(boolean)}), they are mapped to their own payload instead
 * ({@link #loadHeartbeatEvent}): {@code ts_ms}, the time the connector emitted the heartbeat.
 *
 * <h3>Usage Example</h3>
 *
 * <p>Map each SourceRecord to JSON
 *
 * <pre>
 *     DebeziumIO.read()
 *         .withFormatFunction(new SourceRecordJson.SourceRecordJsonMapper()
 * </pre>
 */
@SuppressWarnings({"nullness"})
@SuppressFBWarnings(
    value = "CT_CONSTRUCTOR_THROW",
    justification =
        "Pre-existing finding, not triaged yet."
            + " Making the class final or moving the throwing code"
            + " into a static factory method may fix it.")
public class SourceRecordJson {
  /**
   * Source fields that are already represented in {@link Event.Metadata} (or would collide with an
   * existing metadata key), so they are never added as full metadata extras.
   */
  private static final Set<String> RESERVED_METADATA_KEYS =
      ImmutableSet.of(
          "connector", "version", "name", "db", "database", "schema", "table", "op", "transaction");

  private static final String SCHEMA_TRANSACTION_METADATA_EVENT_KEY_NAME =
      "io.debezium.connector.common.TransactionMetadataKey";

  private static final Gson GSON = new GsonBuilder().serializeNulls().create();

  private final @Nullable Struct value;
  private final @Nullable Event event;
  private final @Nullable TransactionEvent transactionEvent;
  private final @Nullable SchemaChangeEvent schemaChangeEvent;
  private final @Nullable HeartbeatEvent heartbeatEvent;
  private final Map<String, Object> metadataExtras;

  /**
   * Initializer.
   *
   * @param sourceRecord retrieved SourceRecord using a supported SourceConnector
   */
  public SourceRecordJson(@Nullable SourceRecord sourceRecord) {
    this(sourceRecord, false);
  }

  /**
   * Initializer.
   *
   * @param sourceRecord retrieved SourceRecord using a supported SourceConnector
   * @param fullMetadata whether to add {@code op} and the remaining Debezium {@code source} fields
   *     to {@code metadata}
   */
  public SourceRecordJson(@Nullable SourceRecord sourceRecord, boolean fullMetadata) {
    this(sourceRecord, fullMetadata, false);
  }

  /**
   * Initializer.
   *
   * @param sourceRecord retrieved SourceRecord using a supported SourceConnector
   * @param fullMetadata whether to add {@code op} and the remaining Debezium {@code source} fields
   *     to {@code metadata}
   * @param schemaChangeEvents whether to add the schema change payload ({@code databaseName},
   *     {@code schemaName}, {@code ddl}, {@code ts_ms} and {@code tableChanges}) to schema change
   *     events
   */
  public SourceRecordJson(
      @Nullable SourceRecord sourceRecord, boolean fullMetadata, boolean schemaChangeEvents) {
    this(sourceRecord, fullMetadata, schemaChangeEvents, false);
  }

  /**
   * Initializer.
   *
   * @param sourceRecord retrieved SourceRecord using a supported SourceConnector
   * @param fullMetadata whether to add {@code op} and the remaining Debezium {@code source} fields
   *     to {@code metadata}
   * @param schemaChangeEvents whether to add the schema change payload ({@code databaseName},
   *     {@code schemaName}, {@code ddl}, {@code ts_ms} and {@code tableChanges}) to schema change
   *     events
   * @param heartbeatEvents whether to map heartbeat events to their own payload ({@code ts_ms})
   */
  public SourceRecordJson(
      @Nullable SourceRecord sourceRecord,
      boolean fullMetadata,
      boolean schemaChangeEvents,
      boolean heartbeatEvents) {
    if (sourceRecord == null) {
      throw new IllegalArgumentException();
    }

    this.value = (Struct) sourceRecord.value();

    if (this.value == null) {
      this.event = new Event(null, null, null, null);
      this.transactionEvent = null;
      this.schemaChangeEvent = null;
      this.heartbeatEvent = null;
      this.metadataExtras = Collections.emptyMap();
    } else if (isTransactionMetadataEvent(sourceRecord.keySchema())) {
      this.event = null;
      this.transactionEvent = this.loadTransactionEvent();
      this.schemaChangeEvent = null;
      this.heartbeatEvent = null;
      this.metadataExtras = Collections.emptyMap();
    } else if (heartbeatEvents && isHeartbeatEvent(sourceRecord.valueSchema())) {
      this.event = null;
      this.transactionEvent = null;
      this.schemaChangeEvent = null;
      this.heartbeatEvent = this.loadHeartbeatEvent();
      this.metadataExtras = Collections.emptyMap();
    } else {
      Event.Metadata metadata = this.loadMetadata();
      Event.Before before = this.loadBefore();
      Event.After after = this.loadAfter();
      Event.Transaction transaction = this.loadTransaction();

      this.event = new Event(metadata, before, after, transaction);
      this.transactionEvent = null;
      this.schemaChangeEvent =
          schemaChangeEvents && isSchemaChangeEvent(sourceRecord.keySchema())
              ? this.loadSchemaChangeEvent()
              : null;
      this.heartbeatEvent = null;
      this.metadataExtras =
          fullMetadata && metadata != null ? this.loadMetadataExtras() : Collections.emptyMap();
    }
  }

  /**
   * Extracts metadata from the SourceRecord.
   *
   * @return Metadata
   */
  private Event.Metadata loadMetadata() {
    @Nullable Struct source;
    try {
      source = (Struct) this.value.get("source");
    } catch (RuntimeException e) {
      throw new IllegalArgumentException();
    }
    @Nullable String schema;

    if (source == null) {
      return null;
    }

    try {
      // PostgreSQL and SQL server use Schema
      schema = source.getString("schema");
    } catch (DataException e) {
      // MySQL uses file instead
      schema = source.getString("file");
    }

    return new Event.Metadata(
        source.getString("connector"),
        source.getString("version"),
        source.getString("name"),
        source.getString("db"),
        schema,
        source.getString("table"));
  }

  /**
   * Extracts the full metadata extras: the envelope's {@code op} (if the value schema has one),
   * then every field of the Debezium {@code source} block, in schema order, that isn't already
   * represented in {@link Event.Metadata}.
   *
   * @return extra metadata keys, in insertion order
   */
  private Map<String, Object> loadMetadataExtras() {
    Struct source = (Struct) this.value.get("source");
    Map<String, Object> extras = new LinkedHashMap<>();
    if (this.value.schema().field("op") != null) {
      extras.put("op", toJsonFriendly(this.value.get("op")));
    }
    for (Field field : source.schema().fields()) {
      String fieldName = field.name();
      if (!RESERVED_METADATA_KEYS.contains(fieldName)) {
        extras.put(fieldName, toJsonFriendly(source.get(field)));
      }
    }
    return extras;
  }

  private static @Nullable Object toJsonFriendly(@Nullable Object value) {
    // Source fields are flat primitives today; stringify a nested Struct to keep metadata flat.
    return value instanceof Struct ? String.valueOf(value) : value;
  }

  /**
   * Extracts the before field within SourceRecord.
   *
   * @return Before
   */
  private Event.Before loadBefore() {
    @Nullable Struct before;
    try {
      before = (Struct) this.value.get("before");
    } catch (DataException e) {
      return null;
    }
    if (before == null) {
      return null;
    }

    Map<String, Object> fields = new HashMap<>();
    for (Field field : before.schema().fields()) {
      fields.put(field.name(), before.get(field));
    }

    return new Event.Before(fields);
  }

  /**
   * Extracts the after field within SourceRecord.
   *
   * @return After
   */
  private Event.After loadAfter() {
    @Nullable Struct after;
    try {
      after = (Struct) this.value.get("after");
    } catch (DataException e) {
      return null;
    }
    if (after == null) {
      return null;
    }

    Map<String, Object> fields = new HashMap<>();
    for (Field field : after.schema().fields()) {
      fields.put(field.name(), after.get(field));
    }

    return new Event.After(fields);
  }

  /**
   * Extracts the transaction field within SourceRecord, set when the connector has {@code
   * provide.transaction.metadata=true}.
   *
   * @return Transaction
   */
  private Event.Transaction loadTransaction() {
    @Nullable Struct transaction;
    try {
      transaction = (Struct) this.value.get("transaction");
    } catch (DataException e) {
      return null;
    }
    if (transaction == null) {
      return null;
    }

    return new Event.Transaction(
        getStringOrNull(transaction, "id"),
        getInt64OrNull(transaction, "total_order"),
        getInt64OrNull(transaction, "data_collection_order"));
  }

  /**
   * Extracts the payload of a transaction BEGIN/END event.
   *
   * @return TransactionEvent
   */
  private TransactionEvent loadTransactionEvent() {
    @Nullable List<TransactionEvent.DataCollection> dataCollections = null;
    @Nullable List<Struct> dataCollectionStructs = getArrayOrNull(this.value, "data_collections");
    if (dataCollectionStructs != null) {
      dataCollections = new ArrayList<>();
      for (Struct dataCollection : dataCollectionStructs) {
        dataCollections.add(
            new TransactionEvent.DataCollection(
                getStringOrNull(dataCollection, "data_collection"),
                getInt64OrNull(dataCollection, "event_count")));
      }
    }

    return new TransactionEvent(
        getStringOrNull(this.value, "status"),
        getStringOrNull(this.value, "id"),
        getInt64OrNull(this.value, "ts_ms"),
        getInt64OrNull(this.value, "event_count"),
        dataCollections);
  }

  /**
   * Extracts the payload of a schema change event. Connectors emit these unless they have {@code
   * include.schema.changes=false}.
   *
   * @return SchemaChangeEvent
   */
  private SchemaChangeEvent loadSchemaChangeEvent() {
    @Nullable List<SchemaChangeEvent.TableChange> tableChanges = null;
    @Nullable List<Struct> tableChangeStructs = getArrayOrNull(this.value, "tableChanges");
    if (tableChangeStructs != null) {
      tableChanges = new ArrayList<>();
      for (Struct change : tableChangeStructs) {
        // Debezium only sets the id of a dropped table, so its table is null.
        @Nullable Struct table = getStructOrNull(change, "table");
        tableChanges.add(
            new SchemaChangeEvent.TableChange(
                getStringOrNull(change, "type"),
                getStringOrNull(change, "id"),
                table == null
                    ? null
                    : new SchemaChangeEvent.Table(
                        getStringOrNull(table, "defaultCharsetName"),
                        getStringOrNull(table, "comment"),
                        getArrayOrNull(table, "primaryKeyColumnNames"),
                        loadSchemaChangeEventColumns(table))));
      }
    }

    return new SchemaChangeEvent(
        getStringOrNull(this.value, "databaseName"),
        getStringOrNull(this.value, "schemaName"),
        getStringOrNull(this.value, "ddl"),
        getInt64OrNull(this.value, "ts_ms"),
        tableChanges);
  }

  /**
   * Extracts the columns of a schema change's table. Each column becomes a map of every field in
   * the column's schema, in schema order, so all attributes the connector emits are kept.
   *
   * @return columns, or null if the table's schema has no columns field
   */
  private static @Nullable List<Map<String, Object>> loadSchemaChangeEventColumns(Struct table) {
    @Nullable List<Struct> columnStructs = getArrayOrNull(table, "columns");
    if (columnStructs == null) {
      return null;
    }
    List<Map<String, Object>> columns = new ArrayList<>();
    for (Struct column : columnStructs) {
      Map<String, Object> fields = new LinkedHashMap<>();
      for (Field field : column.schema().fields()) {
        fields.put(field.name(), toJsonFriendly(column.get(field)));
      }
      columns.add(fields);
    }
    return columns;
  }

  /**
   * Extracts the payload of a heartbeat event. Connectors only emit these when they have {@code
   * heartbeat.interval.ms} greater than 0.
   *
   * @return HeartbeatEvent
   */
  private HeartbeatEvent loadHeartbeatEvent() {
    return new HeartbeatEvent(getInt64OrNull(this.value, "ts_ms"));
  }

  /**
   * Transforms the extracted data to a JSON string.
   *
   * @return JSON String
   */
  public String toJson() {
    if (this.transactionEvent != null) {
      return this.transactionEvent.toJson();
    }
    if (this.heartbeatEvent != null) {
      return this.heartbeatEvent.toJson();
    }
    JsonObject tree = this.event.toJsonTree(this.metadataExtras);
    if (this.schemaChangeEvent != null) {
      for (Map.Entry<String, JsonElement> entry :
          GSON.toJsonTree(this.schemaChangeEvent).getAsJsonObject().entrySet()) {
        tree.add(entry.getKey(), entry.getValue());
      }
    }
    return GSON.toJson(tree);
  }

  /** {@link SourceRecordJson} implementation. */
  public static class SourceRecordJsonMapper implements SourceRecordMapper<String> {
    private final boolean fullMetadata;
    private final boolean schemaChangeEvents;
    private final boolean heartbeatEvents;

    /** Creates a mapper that emits the default metadata. */
    public SourceRecordJsonMapper() {
      this(false);
    }

    /**
     * Creates a mapper.
     *
     * @param fullMetadata whether to add {@code op} and the remaining Debezium {@code source}
     *     fields to {@code metadata}
     */
    public SourceRecordJsonMapper(boolean fullMetadata) {
      this(fullMetadata, false);
    }

    /**
     * Creates a mapper.
     *
     * @param fullMetadata whether to add {@code op} and the remaining Debezium {@code source}
     *     fields to {@code metadata}
     * @param schemaChangeEvents whether to add the schema change payload to schema change events
     */
    public SourceRecordJsonMapper(boolean fullMetadata, boolean schemaChangeEvents) {
      this(fullMetadata, schemaChangeEvents, false);
    }

    /**
     * Creates a mapper.
     *
     * @param fullMetadata whether to add {@code op} and the remaining Debezium {@code source}
     *     fields to {@code metadata}
     * @param schemaChangeEvents whether to add the schema change payload to schema change events
     * @param heartbeatEvents whether to map heartbeat events to their own payload
     */
    public SourceRecordJsonMapper(
        boolean fullMetadata, boolean schemaChangeEvents, boolean heartbeatEvents) {
      this.fullMetadata = fullMetadata;
      this.schemaChangeEvents = schemaChangeEvents;
      this.heartbeatEvents = heartbeatEvents;
    }

    /** Whether this mapper adds the full Debezium metadata. */
    boolean isFullMetadata() {
      return fullMetadata;
    }

    /** Whether this mapper adds the schema change payload to schema change events. */
    boolean isSchemaChangeEvents() {
      return schemaChangeEvents;
    }

    /** Whether this mapper maps heartbeat events to their own payload. */
    boolean isHeartbeatEvents() {
      return heartbeatEvents;
    }

    @Override
    public String mapSourceRecord(SourceRecord sourceRecord) throws Exception {
      return new SourceRecordJson(sourceRecord, fullMetadata, schemaChangeEvents, heartbeatEvents)
          .toJson();
    }
  }

  /** Depicts a SourceRecord as an Event in order for it to be mapped as JSON. */
  @SuppressWarnings("unused") // Unused params are validated as JSON
  static class Event implements Serializable {
    private final SourceRecordJson.Event.Metadata metadata;
    private final SourceRecordJson.Event.Before before;
    private final SourceRecordJson.Event.After after;
    private final SourceRecordJson.Event.Transaction transaction;

    /**
     * Event Initializer.
     *
     * @param metadata Metadata retrieved from SourceRecord
     * @param before Before data retrieved from SourceRecord
     * @param after After data retrieved from SourceRecord
     * @param transaction Transaction block retrieved from SourceRecord
     */
    public Event(
        SourceRecordJson.Event.Metadata metadata,
        SourceRecordJson.Event.Before before,
        SourceRecordJson.Event.After after,
        SourceRecordJson.Event.Transaction transaction) {
      this.metadata = metadata;
      this.before = before;
      this.after = after;
      this.transaction = transaction;
    }

    /**
     * Transforms the Event to a JSON string.
     *
     * @return JSON String
     */
    public String toJson() {
      return toJson(Collections.emptyMap());
    }

    /**
     * Transforms the Event to a JSON string, appending the given extra keys to {@code metadata}
     * after {@code table}. The {@code transaction} key is omitted when the record has none.
     *
     * @param extras Additional metadata keys, in iteration order
     * @return JSON String
     */
    String toJson(Map<String, Object> extras) {
      return GSON.toJson(toJsonTree(extras));
    }

    /**
     * Transforms the Event to a JSON tree, appending the given extra keys to {@code metadata} after
     * {@code table}. The {@code transaction} key is omitted when the record has none.
     *
     * @param extras Additional metadata keys, in iteration order
     * @return JSON tree
     */
    JsonObject toJsonTree(Map<String, Object> extras) {
      JsonObject tree = GSON.toJsonTree(this).getAsJsonObject();
      if (transaction == null) {
        tree.remove("transaction");
      }
      if (extras.isEmpty() || metadata == null) {
        return tree;
      }
      // Gson can't flatten a map into an object, so append the extras to the metadata tree.
      JsonObject metadataJson = tree.getAsJsonObject("metadata");
      for (Map.Entry<String, Object> extra : extras.entrySet()) {
        metadataJson.add(extra.getKey(), GSON.toJsonTree(extra.getValue()));
      }
      return tree;
    }

    /** Depicts the metadata within a SourceRecord. It has valuable fields. */
    @SuppressWarnings("unused") // Unused params are validated as JSON
    static class Metadata implements Serializable {
      private final @Nullable String connector;
      private final @Nullable String version;
      private final @Nullable String name;
      private final @Nullable String database;
      private final @Nullable String schema;
      private final @Nullable String table;

      /**
       * Metadata Initializer.
       *
       * @param connector Connector used
       * @param version Connector version
       * @param name Connector name
       * @param database DB name
       * @param schema Schema name
       * @param table Table name
       */
      public Metadata(
          @Nullable String connector,
          @Nullable String version,
          @Nullable String name,
          @Nullable String database,
          @Nullable String schema,
          @Nullable String table) {
        this.connector = connector;
        this.version = version;
        this.name = name;
        this.database = database;
        this.schema = schema;
        this.table = table;
      }
    }

    /** Depicts the before field within SourceRecord. */
    static class Before implements Serializable {
      private final @Nullable Map<String, Object> fields;

      /**
       * Before Initializer.
       *
       * @param fields Key - Value map with information within Before
       */
      public Before(@Nullable Map<String, Object> fields) {
        this.fields = fields;
      }
    }

    /** Depicts the after field within SourceRecord. */
    static class After implements Serializable {
      private final @Nullable Map<String, Object> fields;

      /**
       * After Initializer.
       *
       * @param fields Key - Value map with information within After
       */
      public After(@Nullable Map<String, Object> fields) {
        this.fields = fields;
      }
    }

    /** Depicts the transaction field within SourceRecord. */
    @SuppressWarnings("unused") // Unused params are validated as JSON
    static class Transaction implements Serializable {
      private final @Nullable String id;

      @SerializedName("total_order")
      private final @Nullable Long totalOrder;

      @SerializedName("data_collection_order")
      private final @Nullable Long dataCollectionOrder;

      /**
       * Transaction Initializer.
       *
       * @param id Transaction id
       * @param totalOrder Position of the event among all events of the transaction
       * @param dataCollectionOrder Position of the event among the events of its data collection
       */
      public Transaction(
          @Nullable String id, @Nullable Long totalOrder, @Nullable Long dataCollectionOrder) {
        this.id = id;
        this.totalOrder = totalOrder;
        this.dataCollectionOrder = dataCollectionOrder;
      }
    }
  }

  /** Depicts a transaction BEGIN/END SourceRecord as a TransactionEvent to be mapped as JSON. */
  @SuppressWarnings("unused") // Unused params are validated as JSON
  static class TransactionEvent implements Serializable {
    private final @Nullable String status;
    private final @Nullable String id;

    @SerializedName("ts_ms")
    private final @Nullable Long tsMs;

    @SerializedName("event_count")
    private final @Nullable Long eventCount;

    @SerializedName("data_collections")
    private final @Nullable List<DataCollection> dataCollections;

    /**
     * TransactionEvent Initializer.
     *
     * @param status {@code BEGIN} or {@code END}
     * @param id Transaction id
     * @param tsMs Time the transaction began or ended, in milliseconds
     * @param eventCount Number of events in the transaction, only set on {@code END}
     * @param dataCollections Number of events per data collection, only set on {@code END}
     */
    public TransactionEvent(
        @Nullable String status,
        @Nullable String id,
        @Nullable Long tsMs,
        @Nullable Long eventCount,
        @Nullable List<DataCollection> dataCollections) {
      this.status = status;
      this.id = id;
      this.tsMs = tsMs;
      this.eventCount = eventCount;
      this.dataCollections = dataCollections;
    }

    /**
     * Transforms the TransactionEvent to a JSON string.
     *
     * @return JSON String
     */
    public String toJson() {
      return GSON.toJson(this);
    }

    /** Depicts an entry of the data_collections field within SourceRecord. */
    @SuppressWarnings("unused") // Unused params are validated as JSON
    static class DataCollection implements Serializable {
      @SerializedName("data_collection")
      private final @Nullable String dataCollection;

      @SerializedName("event_count")
      private final @Nullable Long eventCount;

      /**
       * DataCollection Initializer.
       *
       * @param dataCollection Data collection (table) name
       * @param eventCount Number of events of the transaction in this data collection
       */
      public DataCollection(@Nullable String dataCollection, @Nullable Long eventCount) {
        this.dataCollection = dataCollection;
        this.eventCount = eventCount;
      }
    }
  }

  /**
   * Depicts the payload of a schema change SourceRecord, added to its JSON after {@code metadata},
   * {@code before} and {@code after}.
   */
  @SuppressWarnings("unused") // Unused params are validated as JSON
  static class SchemaChangeEvent implements Serializable {

    private final @Nullable String databaseName;
    private final @Nullable String schemaName;
    private final @Nullable String ddl;

    @SerializedName("ts_ms")
    private final @Nullable Long tsMs;

    private final @Nullable List<TableChange> tableChanges;

    /**
     * SchemaChangeEvent Initializer.
     *
     * @param databaseName Database the DDL statement was applied to
     * @param schemaName Schema the DDL statement was applied to, null for MySQL
     * @param ddl DDL statement that changed the schema. For SQL Server and Db2, null for snapshot
     *     events and the literal {@code "N/A"} for live changes
     * @param tsMs Time the connector processed the event, in milliseconds
     * @param tableChanges Tables created, altered or dropped by the DDL statement
     */
    public SchemaChangeEvent(
        @Nullable String databaseName,
        @Nullable String schemaName,
        @Nullable String ddl,
        @Nullable Long tsMs,
        @Nullable List<TableChange> tableChanges) {
      this.databaseName = databaseName;
      this.schemaName = schemaName;
      this.ddl = ddl;
      this.tsMs = tsMs;
      this.tableChanges = tableChanges;
    }

    /** Depicts an entry of the tableChanges field within SourceRecord. */
    static class TableChange implements Serializable {
      private final @Nullable String type;
      private final @Nullable String id;
      private final @Nullable Table table;

      /**
       * TableChange Initializer.
       *
       * @param type Kind of change: {@code CREATE}, {@code ALTER} or {@code DROP}
       * @param id Fully qualified table id, for example {@code "inventory"."customers"}
       * @param table Table definition after the change, null for a {@code DROP}
       */
      public TableChange(@Nullable String type, @Nullable String id, @Nullable Table table) {
        this.type = type;
        this.id = id;
        this.table = table;
      }
    }

    /** Depicts the table field of a tableChanges entry within SourceRecord. */
    static class Table implements Serializable {
      private final @Nullable String defaultCharsetName;
      private final @Nullable String comment;
      private final @Nullable List<String> primaryKeyColumnNames;
      private final @Nullable List<Map<String, Object>> columns;

      /**
       * Table Initializer.
       *
       * @param defaultCharsetName Default character set of the table
       * @param comment Table comment
       * @param primaryKeyColumnNames Names of the primary key columns
       * @param columns Columns of the table, each a map of every field Debezium emits for it
       */
      public Table(
          @Nullable String defaultCharsetName,
          @Nullable String comment,
          @Nullable List<String> primaryKeyColumnNames,
          @Nullable List<Map<String, Object>> columns) {
        this.defaultCharsetName = defaultCharsetName;
        this.comment = comment;
        this.primaryKeyColumnNames = primaryKeyColumnNames;
        this.columns = columns;
      }
    }
  }

  /** Depicts a heartbeat SourceRecord as a HeartbeatEvent to be mapped as JSON. */
  @SuppressWarnings("unused") // Unused params are validated as JSON
  static class HeartbeatEvent implements Serializable {
    @SerializedName("ts_ms")
    private final @Nullable Long tsMs;

    /**
     * HeartbeatEvent Initializer.
     *
     * @param tsMs Time the connector emitted the heartbeat, in milliseconds
     */
    public HeartbeatEvent(@Nullable Long tsMs) {
      this.tsMs = tsMs;
    }

    /**
     * Transforms the HeartbeatEvent to a JSON string.
     *
     * @return JSON String
     */
    public String toJson() {
      return GSON.toJson(this);
    }
  }

  /**
   * Whether the record is a transaction BEGIN/END event, emitted when {@code
   * provide.transaction.metadata} is enabled. These are identified by their key schema name.
   */
  private static boolean isTransactionMetadataEvent(@Nullable Schema keySchema) {
    return keySchema != null && SCHEMA_TRANSACTION_METADATA_EVENT_KEY_NAME.equals(keySchema.name());
  }

  /**
   * Whether the record is a schema change event, which connectors emit unless {@code
   * include.schema.changes} is disabled. These are identified by their key schema name, {@code
   * io.debezium.connector.<connector>.SchemaChangeKey}, for every connector.
   */
  private static boolean isSchemaChangeEvent(@Nullable Schema keySchema) {
    return SchemaFactory.get().isSchemaChangeSchema(keySchema);
  }

  /**
   * Whether the record is a heartbeat event, emitted when {@code heartbeat.interval.ms} is greater
   * than 0. These are identified by their value schema name, {@code
   * io.debezium.connector.common.Heartbeat}, for every connector.
   */
  private static boolean isHeartbeatEvent(@Nullable Schema valueSchema) {
    return SchemaFactory.get().isHeartBeatSchema(valueSchema);
  }

  /** Returns the string field's value, or null if the struct's schema has no such field. */
  private static @Nullable String getStringOrNull(Struct s, String name) {
    return s.schema().field(name) != null ? s.getString(name) : null;
  }

  /** Returns the int64 field's value, or null if the struct's schema has no such field. */
  private static @Nullable Long getInt64OrNull(Struct s, String name) {
    return s.schema().field(name) != null ? s.getInt64(name) : null;
  }

  /** Returns the array field's value, or null if the struct's schema has no such field. */
  private static <T> @Nullable List<T> getArrayOrNull(Struct s, String name) {
    return s.schema().field(name) != null ? s.getArray(name) : null;
  }

  /** Returns the struct field's value, or null if the struct's schema has no such field. */
  private static @Nullable Struct getStructOrNull(Struct s, String name) {
    return s.schema().field(name) != null ? s.getStruct(name) : null;
  }
}
