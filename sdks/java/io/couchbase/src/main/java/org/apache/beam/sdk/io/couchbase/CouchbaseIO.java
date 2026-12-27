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
package org.apache.beam.sdk.io.couchbase;

import static org.apache.beam.sdk.util.Preconditions.checkArgumentNotNull;
import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;
import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.ClusterOptions;
import com.couchbase.client.java.ReactiveCollection;
import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import com.couchbase.client.java.query.QueryOptions;
import com.couchbase.client.java.query.QueryScanConsistency;
import com.couchbase.client.java.query.ReactiveQueryResult;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.auto.value.AutoValue;
import java.io.Serializable;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.beam.sdk.coders.CannotProvideCoderException;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Impulse;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Redistribute;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.SerializableFunctions;
import org.apache.beam.sdk.transforms.display.DisplayData;
import org.apache.beam.sdk.util.RowJson.RowJsonDeserializer;
import org.apache.beam.sdk.util.RowJsonUtils;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PDone;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.MoreObjects;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * IO to read and write on <a href="https://www.couchbase.com/">Couchbase</a>.
 *
 * <p>Supports Couchbase Server 8.0 and later, using the Couchbase Java SDK 3.x. Use a {@code
 * couchbases://} connection string to connect over TLS.
 *
 * <h3>Reading from Couchbase</h3>
 *
 * <p>{@link CouchbaseIO#read()} runs a SQL++ query and emits each result row as a {@link
 * JsonObject}. If the {@link ConnectionConfiguration} sets a bucket, the query runs in its scope
 * and can name collections without qualifying them:
 *
 * <pre>{@code
 * PCollection<JsonObject> airlines =
 *     pipeline.apply(CouchbaseIO.read()
 *         .withConnectionConfiguration(
 *             CouchbaseIO.ConnectionConfiguration.create("couchbase://host")
 *                 .withUsername(username)
 *                 .withPassword(password)
 *                 .withBucket("travel")
 *                 .withScope("inventory"))
 *         .withQuery("SELECT a.* FROM airline a WHERE a.country = $country")
 *         .withNamedParameter("country", "United Kingdom"));
 * }</pre>
 *
 * <p>Pass values with {@link Read#withNamedParameter} or {@link Read#withPositionalParameters}
 * rather than building them into the query string. Use {@link Read#withScanConsistency} with {@link
 * QueryScanConsistency#REQUEST_PLUS} when the read must see all prior mutations.
 *
 * <p>Use {@link Read#withRowMapper} to convert each row to another type, and {@link Read#withCoder}
 * to set its coder when Beam can't infer one:
 *
 * <pre>{@code
 * PCollection<String> names =
 *     pipeline.apply(CouchbaseIO.read()
 *         .withConnectionConfiguration(config)
 *         .withQuery("SELECT a.name FROM airline a")
 *         .withRowMapper(row -> row.getString("name"))
 *         .withCoder(StringUtf8Coder.of()));
 * }</pre>
 *
 * <p>{@link CouchbaseIO#readRows(Schema)} emits {@link Row}s with the given schema, so the output
 * can be used with Beam SQL and other schema-aware transforms. Fields not in the schema are
 * ignored; a field missing from a row is null if the schema declares it nullable, otherwise the
 * read fails.
 *
 * <p>The query runs as a single request on one worker, because the client can't split a SQL++
 * query. Use {@link Read#withRedistribute} to spread the output across workers for the steps that
 * follow. If the read is retried, the query runs again from the start; with the default scan
 * consistency the retry may see a different result.
 *
 * <p>The user needs the Query Select role on the collections the query reads.
 *
 * <h3>Writing to Couchbase</h3>
 *
 * <p>{@link CouchbaseIO#write()} upserts each element of a {@link PCollection} as a JSON document
 * into a collection. You provide a {@link ConnectionConfiguration}, a function that returns the
 * document ID and operation for an element, and a function that returns its content as a {@link
 * JsonObject}:
 *
 * <pre>{@code
 * pipeline
 *     .apply(...)
 *     .apply(CouchbaseIO.<Airline>write()
 *         .withConnectionConfiguration(
 *             CouchbaseIO.ConnectionConfiguration.create("couchbase://host")
 *                 .withUsername(username)
 *                 .withPassword(password)
 *                 .withBucket("travel")
 *                 .withScope("inventory")
 *                 .withCollection("airline"))
 *         .withRowMutationInformationFn(airline ->
 *             CouchbaseIO.RowMutationInformation.of(airline.getId(),
 *                 CouchbaseIO.RowMutationInformation.MutationType.UPSERT))
 *         .withFormatFunction(airline -> JsonObject.create().put("name", airline.getName())));
 * }</pre>
 *
 * <p>Documents are written with UPSERT, so a document that already exists is overwritten. If a
 * bundle fails, the runner retries it. Repeating an upsert with the same ID and content does not
 * create another document. Writes are not exactly-once; concurrent writes to the same ID can affect
 * the final content.
 *
 * <p>The mutation-information function supplies a document ID and operation. Only UPSERT is
 * supported; delete operations are not supported in this version.
 *
 * <p>The user needs the Data Writer role on the target collection.
 *
 * <p>Elements are buffered and written in batches of {@value #DEFAULT_BATCH_SIZE} (see {@link
 * Write#withBatchSize}), with at most {@value #DEFAULT_MAX_CONCURRENCY} upserts in flight per batch
 * (see {@link Write#withMaxConcurrency}). Within each batch, only the last encountered value for
 * each document ID is written. Beam collections are unordered: this is not a latest-event
 * guarantee, and there is no ordering guarantee across batches or workers.
 *
 * <p>The password is serialized with the pipeline. Read it from a secret manager when building the
 * pipeline rather than hardcoding it.
 */
public class CouchbaseIO {

  static final int DEFAULT_BATCH_SIZE = 500;
  static final int DEFAULT_MAX_CONCURRENCY = 32;
  private static final Duration BUCKET_READY_TIMEOUT = Duration.ofSeconds(30);

  private CouchbaseIO() {}

  /**
   * Returns a transform that runs a SQL++ query and emits each result row as a {@link JsonObject}.
   * Use {@link Read#withRowMapper} to emit another type.
   */
  public static Read<JsonObject> read() {
    return new AutoValue_CouchbaseIO_Read.Builder<JsonObject>()
        .setScanConsistency(QueryScanConsistency.NOT_BOUNDED)
        .setRowMapper(SerializableFunctions.identity())
        .setCoder(JsonObjectCoder.of())
        .setRedistribute(false)
        .build();
  }

  /**
   * Returns a transform that runs a SQL++ query and converts each result row to a {@link Row} with
   * the given schema. Fields not in the schema are ignored. A field missing from the row is null if
   * the schema declares it nullable; otherwise the read fails. A value that doesn't match its field
   * type also fails the read, with an error naming the field.
   *
   * <p>Throws if the schema has a field type that can't be read from JSON, such as {@code BYTES}.
   */
  public static Read<Row> readRows(Schema schema) {
    return read().withRowMapper(new JsonToRowFn(schema)).withCoder(RowCoder.of(schema));
  }

  /**
   * Returns a transform that upserts each element as a JSON document. Defaults: batch size {@value
   * #DEFAULT_BATCH_SIZE}, max concurrency {@value #DEFAULT_MAX_CONCURRENCY}.
   */
  public static <T> Write<T> write() {
    return new AutoValue_CouchbaseIO_Write.Builder<T>()
        .setBatchSize(DEFAULT_BATCH_SIZE)
        .setMaxConcurrency(DEFAULT_MAX_CONCURRENCY)
        .build();
  }

  @AutoValue
  public abstract static class ConnectionConfiguration implements Serializable {
    abstract String connectionString();

    abstract @Nullable String username();

    abstract @Nullable String password();

    abstract @Nullable String bucket();

    abstract String scope(); // default "_default"

    abstract String collection(); // default "_default"

    abstract Builder toBuilder();

    @AutoValue.Builder
    abstract static class Builder {
      abstract Builder setConnectionString(String connectionString);

      abstract Builder setUsername(String username);

      abstract Builder setPassword(String password);

      abstract Builder setBucket(String bucket);

      abstract Builder setScope(String scope);

      abstract Builder setCollection(String collection);

      abstract ConnectionConfiguration build();
    }

    public static ConnectionConfiguration create(String connectionString) {
      return new AutoValue_CouchbaseIO_ConnectionConfiguration.Builder()
          .setConnectionString(connectionString)
          .setScope("_default")
          .setCollection("_default")
          .build();
    }

    /** Sets the username used to authenticate to the cluster. */
    public ConnectionConfiguration withUsername(String username) {
      return toBuilder().setUsername(username).build();
    }

    /** Sets the password used to authenticate to the cluster. */
    public ConnectionConfiguration withPassword(String password) {
      return toBuilder().setPassword(password).build();
    }

    /** Sets the bucket to read from or write to. */
    public ConnectionConfiguration withBucket(String bucket) {
      return toBuilder().setBucket(bucket).build();
    }

    /** Sets the scope within the bucket. Defaults to {@code _default}. */
    public ConnectionConfiguration withScope(String scope) {
      return toBuilder().setScope(scope).build();
    }

    /** Sets the collection within the scope. Defaults to {@code _default}. */
    public ConnectionConfiguration withCollection(String collection) {
      return toBuilder().setCollection(collection).build();
    }

    // Omits the collection, which only Write uses.
    void populateDisplayData(DisplayData.Builder builder) {
      builder.add(DisplayData.item("connectionString", connectionString()));
      builder.addIfNotNull(DisplayData.item("username", username()));
      builder.addIfNotNull(DisplayData.item("bucket", bucket()));
      builder.add(DisplayData.item("scope", scope()));
    }

    // Hand-written so the password is never logged; AutoValue's generated toString includes it.
    @Override
    public final String toString() {
      return MoreObjects.toStringHelper(this)
          .add("connectionString", connectionString())
          .add("username", username())
          .add("bucket", bucket())
          .add("scope", scope())
          .add("collection", collection())
          .toString();
    }

    Cluster connect() {
      String user = checkStateNotNull(username(), "username is required");
      String pass = checkStateNotNull(password(), "password is required");
      return Cluster.connect(connectionString(), ClusterOptions.clusterOptions(user, pass));
    }
  }

  /** A {@link PTransform} that runs a SQL++ query and emits one element per result row. */
  @AutoValue
  public abstract static class Read<T> extends PTransform<PBegin, PCollection<T>> {
    abstract @Nullable ConnectionConfiguration connectionConfiguration();

    abstract @Nullable String query();

    abstract @Nullable JsonObject namedParameters();

    abstract @Nullable JsonArray positionalParameters();

    abstract QueryScanConsistency scanConsistency();

    abstract SerializableFunction<JsonObject, T> rowMapper();

    abstract @Nullable Coder<T> coder();

    abstract boolean redistribute();

    abstract @Nullable Integer redistributeNumKeys();

    abstract Builder<T> toBuilder();

    @AutoValue.Builder
    abstract static class Builder<T> {
      abstract Builder<T> setConnectionConfiguration(@Nullable ConnectionConfiguration config);

      abstract Builder<T> setQuery(@Nullable String query);

      abstract Builder<T> setNamedParameters(@Nullable JsonObject namedParameters);

      abstract Builder<T> setPositionalParameters(@Nullable JsonArray positionalParameters);

      abstract Builder<T> setScanConsistency(QueryScanConsistency scanConsistency);

      abstract Builder<T> setRowMapper(SerializableFunction<JsonObject, T> rowMapper);

      abstract Builder<T> setCoder(@Nullable Coder<T> coder);

      abstract Builder<T> setRedistribute(boolean redistribute);

      abstract Builder<T> setRedistributeNumKeys(@Nullable Integer redistributeNumKeys);

      abstract Read<T> build();
    }

    /**
     * Sets the cluster and credentials. If a bucket is set, the query runs in the configured scope,
     * so it can name collections without qualifying them; otherwise it runs at cluster level. The
     * configured collection is not used: the query names what it reads.
     */
    public Read<T> withConnectionConfiguration(ConnectionConfiguration config) {
      return toBuilder().setConnectionConfiguration(config).build();
    }

    /**
     * Sets the SQL++ query. Include {@code META().id} in the projection if the document ID is
     * needed.
     */
    public Read<T> withQuery(String query) {
      return toBuilder().setQuery(query).build();
    }

    /** Adds a value for the named parameter {@code $name} in the query. */
    public Read<T> withNamedParameter(String name, Object value) {
      JsonObject current = namedParameters();
      JsonObject parameters =
          current == null ? JsonObject.create() : JsonObject.from(current.toMap());
      return toBuilder().setNamedParameters(parameters.put(name, value)).build();
    }

    /** Sets the values for the positional parameters {@code $1}, {@code $2}, ... in the query. */
    public Read<T> withPositionalParameters(Object... values) {
      return toBuilder().setPositionalParameters(JsonArray.from(values)).build();
    }

    /**
     * Sets the scan consistency. Defaults to {@link QueryScanConsistency#NOT_BOUNDED}; use {@link
     * QueryScanConsistency#REQUEST_PLUS} when the read must see all prior mutations.
     */
    public Read<T> withScanConsistency(QueryScanConsistency scanConsistency) {
      return toBuilder().setScanConsistency(scanConsistency).build();
    }

    /**
     * Sets the function that converts each result row to the output type. It runs inside the read,
     * before any redistribute. Resets any coder set with {@link #withCoder}, because that coder was
     * for the previous output type.
     */
    @SuppressWarnings("unchecked")
    public <OutputT> Read<OutputT> withRowMapper(
        SerializableFunction<JsonObject, OutputT> rowMapper) {
      // Replace both type-dependent fields before building the new output type.
      Builder<OutputT> builder = (Builder<OutputT>) toBuilder();
      return builder.setRowMapper(rowMapper).setCoder(null).build();
    }

    /**
     * Sets the output coder. Required when it can't be inferred from {@link #withRowMapper}, for
     * example when the parsing function is a lambda.
     */
    public Read<T> withCoder(Coder<T> coder) {
      return toBuilder().setCoder(coder).build();
    }

    /**
     * Redistributes the output after parsing, so the shuffle carries the parsed type.
     * Redistributing the default {@link JsonObject} output is costly; use {@link #withRowMapper}
     * first.
     */
    public Read<T> withRedistribute() {
      return toBuilder().setRedistribute(true).build();
    }

    /** Sets the number of keys to redistribute into. Requires {@link #withRedistribute()}. */
    public Read<T> withRedistributeNumKeys(int redistributeNumKeys) {
      checkArgument(
          redistributeNumKeys > 0, "redistributeNumKeys must be > 0, got %s", redistributeNumKeys);
      return toBuilder().setRedistributeNumKeys(redistributeNumKeys).build();
    }

    @Override
    public PCollection<T> expand(PBegin input) {
      ConnectionConfiguration config =
          checkArgumentNotNull(
              connectionConfiguration(), "withConnectionConfiguration() is required");
      checkArgument(query() != null, "withQuery() is required");
      checkArgument(
          config.username() != null, "ConnectionConfiguration.withUsername() is required");
      checkArgument(
          config.password() != null, "ConnectionConfiguration.withPassword() is required");
      checkArgument(
          namedParameters() == null || positionalParameters() == null,
          "withNamedParameter() and withPositionalParameters() cannot be combined");
      checkArgument(
          redistributeNumKeys() == null || redistribute(),
          "withRedistributeNumKeys() requires withRedistribute()");

      PCollection<T> output =
          input
              .apply("Impulse", Impulse.create())
              .apply("Query", ParDo.of(new ReadFn<>(this)))
              .setCoder(outputCoder(input.getPipeline().getCoderRegistry()));
      if (redistribute()) {
        output =
            output.apply(
                "Redistribute",
                Redistribute.<T>arbitrarily().withNumBuckets(redistributeNumKeys()));
      }
      return output;
    }

    private Coder<T> outputCoder(CoderRegistry registry) {
      Coder<T> coder = coder();
      if (coder != null) {
        return coder;
      }
      try {
        return registry.getCoder(TypeDescriptors.outputOf(rowMapper()));
      } catch (CannotProvideCoderException e) {
        throw new IllegalArgumentException(
            "Unable to infer a coder for the output of withRowMapper(); set one with withCoder()",
            e);
      }
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      ConnectionConfiguration config = connectionConfiguration();
      if (config != null) {
        config.populateDisplayData(builder);
      }
      builder.addIfNotNull(DisplayData.item("query", query()));
      builder.add(DisplayData.item("scanConsistency", scanConsistency().name()));
      builder.add(DisplayData.item("redistribute", redistribute()));
      builder.addIfNotNull(DisplayData.item("redistributeNumKeys", redistributeNumKeys()));
    }
  }

  // Runs the whole query in one call: a SQL++ query can't be split by the client. A retried
  // bundle runs it again from the start.
  static class ReadFn<T> extends DoFn<byte[], T> {
    private final ConnectionConfiguration config;
    private final String query;
    private final @Nullable JsonObject namedParameters;
    private final @Nullable JsonArray positionalParameters;
    private final QueryScanConsistency scanConsistency;
    private final SerializableFunction<JsonObject, T> rowMapper;

    private transient @MonotonicNonNull Cluster cluster;

    ReadFn(Read<T> spec) {
      this.config = checkStateNotNull(spec.connectionConfiguration());
      this.query = checkStateNotNull(spec.query());
      this.namedParameters = spec.namedParameters();
      this.positionalParameters = spec.positionalParameters();
      this.scanConsistency = spec.scanConsistency();
      this.rowMapper = spec.rowMapper();
    }

    @Setup
    public void setup() {
      Cluster connected = config.connect();
      try {
        String bucket = config.bucket();
        if (bucket != null) {
          connected.bucket(bucket).waitUntilReady(BUCKET_READY_TIMEOUT);
        }
        cluster = connected;
      } catch (RuntimeException failure) {
        try {
          connected.disconnect();
        } catch (RuntimeException cleanupFailure) {
          failure.addSuppressed(cleanupFailure);
        }
        throw failure;
      }
    }

    @ProcessElement
    public void processElement(OutputReceiver<T> out) {
      Cluster connected = checkStateNotNull(cluster);
      QueryOptions options = QueryOptions.queryOptions().scanConsistency(scanConsistency);
      if (namedParameters != null) {
        options.parameters(namedParameters);
      } else if (positionalParameters != null) {
        options.parameters(positionalParameters);
      }
      String bucket = config.bucket();
      Mono<ReactiveQueryResult> result =
          bucket == null
              ? connected.reactive().query(query, options)
              : connected.bucket(bucket).scope(config.scope()).reactive().query(query, options);
      // toStream() pulls rows with backpressure on this thread, so the full result set is never
      // buffered; closing it cancels the query if parsing fails part way.
      try (Stream<JsonObject> rows =
          result.flatMapMany(ReactiveQueryResult::rowsAsObject).toStream()) {
        rows.forEach(row -> out.output(rowMapper.apply(row)));
      }
    }

    @Teardown
    public void teardown() {
      if (cluster != null) {
        cluster.disconnect();
      }
    }
  }

  static class JsonToRowFn implements SerializableFunction<JsonObject, Row> {
    private final RowJsonDeserializer deserializer;

    // ObjectMapper isn't serializable, so each worker builds its own.
    private transient @MonotonicNonNull ObjectMapper mapper;

    JsonToRowFn(Schema schema) {
      this.deserializer = RowJsonDeserializer.forSchema(schema);
    }

    @Override
    public Row apply(JsonObject json) {
      ObjectMapper m = mapper;
      if (m == null) {
        m = RowJsonUtils.newObjectMapperWith(deserializer);
        mapper = m;
      }
      return RowJsonUtils.jsonToRow(m, json.toString());
    }
  }

  /** The document ID and operation to apply for one input element. */
  @AutoValue
  public abstract static class RowMutationInformation implements Serializable {
    RowMutationInformation() {}

    /** Supported document operations. Only UPSERT is supported in this version. */
    public enum MutationType {
      /** Creates a document or replaces its existing content. */
      UPSERT
    }

    /** Creates mutation information for a non-empty document ID and supported operation. */
    public static RowMutationInformation of(String documentId, MutationType mutationType) {
      checkArgument(documentId != null && !documentId.isEmpty(), "Document ID must not be empty");
      checkArgument(mutationType != null, "Mutation type is required");
      return new AutoValue_CouchbaseIO_RowMutationInformation(documentId, mutationType);
    }

    /** Returns the document ID. */
    public abstract String getDocumentId();

    /** Returns the document operation. */
    public abstract MutationType getMutationType();
  }

  /**
   * A {@link PTransform} that upserts elements into a Couchbase collection.
   *
   * <p>Within each batch, only the last encountered value for each document ID is written. Writes
   * across batches or workers have no ordering guarantee.
   */
  @AutoValue
  public abstract static class Write<T> extends PTransform<PCollection<T>, PDone> {
    abstract @Nullable ConnectionConfiguration connectionConfiguration();

    abstract @Nullable SerializableFunction<T, RowMutationInformation> rowMutationInformationFn();

    abstract @Nullable SerializableFunction<T, JsonObject> formatFunction();

    abstract int batchSize();

    abstract int maxConcurrency();

    abstract Builder<T> toBuilder();

    @AutoValue.Builder
    abstract static class Builder<T> {
      abstract Builder<T> setConnectionConfiguration(ConnectionConfiguration config);

      abstract Builder<T> setRowMutationInformationFn(
          SerializableFunction<T, RowMutationInformation> rowMutationInformationFn);

      abstract Builder<T> setFormatFunction(SerializableFunction<T, JsonObject> formatFunction);

      abstract Builder<T> setBatchSize(int batchSize);

      abstract Builder<T> setMaxConcurrency(int maxConcurrency);

      abstract Write<T> build();
    }

    /** Sets the cluster, credentials and target collection. */
    public Write<T> withConnectionConfiguration(ConnectionConfiguration config) {
      return toBuilder().setConnectionConfiguration(config).build();
    }

    /**
     * Sets the function returning the document ID and operation for each input element. Only {@link
     * RowMutationInformation.MutationType#UPSERT} is currently supported. The function must return
     * non-null mutation information.
     */
    public Write<T> withRowMutationInformationFn(
        SerializableFunction<T, RowMutationInformation> rowMutationInformationFn) {
      return toBuilder().setRowMutationInformationFn(rowMutationInformationFn).build();
    }

    /**
     * Sets the function that returns the document content for an element. It must return a new
     * {@link JsonObject} on each call, because the object is buffered and written later.
     */
    public Write<T> withFormatFunction(SerializableFunction<T, JsonObject> formatFunction) {
      return toBuilder().setFormatFunction(formatFunction).build();
    }

    /**
     * Sets the number of input elements buffered before they are written, before deduplication by
     * document ID. Must be positive.
     */
    public Write<T> withBatchSize(int batchSize) {
      checkArgument(batchSize > 0, "batchSize must be > 0, got %s", batchSize);
      return toBuilder().setBatchSize(batchSize).build();
    }

    /** Sets the maximum number of in-flight upserts per batch. Must be positive. */
    public Write<T> withMaxConcurrency(int maxConcurrency) {
      checkArgument(maxConcurrency > 0, "maxConcurrency must be > 0, got %s", maxConcurrency);
      return toBuilder().setMaxConcurrency(maxConcurrency).build();
    }

    @Override
    public PDone expand(PCollection<T> input) {
      ConnectionConfiguration config =
          checkArgumentNotNull(
              connectionConfiguration(), "withConnectionConfiguration() is required");
      checkArgument(
          rowMutationInformationFn() != null, "withRowMutationInformationFn() is required");
      checkArgument(formatFunction() != null, "withFormatFunction() is required");
      checkArgument(config.bucket() != null, "ConnectionConfiguration.withBucket() is required");
      checkArgument(
          config.username() != null, "ConnectionConfiguration.withUsername() is required");
      checkArgument(
          config.password() != null, "ConnectionConfiguration.withPassword() is required");
      input.apply(ParDo.of(new WriteFn<>(this)));
      return PDone.in(input.getPipeline());
    }

    @Override
    public void populateDisplayData(DisplayData.Builder builder) {
      super.populateDisplayData(builder);
      ConnectionConfiguration config = connectionConfiguration();
      if (config != null) {
        config.populateDisplayData(builder);
        builder.add(DisplayData.item("collection", config.collection()));
      }
      builder.add(DisplayData.item("batchSize", batchSize()));
      builder.add(DisplayData.item("maxConcurrency", maxConcurrency()));
    }
  }

  static class WriteFn<T> extends DoFn<T, Void> {
    private final ConnectionConfiguration config;
    private final SerializableFunction<T, RowMutationInformation> rowMutationInformationFn;
    private final SerializableFunction<T, JsonObject> formatFunction;
    private final int batchSize;
    private final int maxConcurrency;

    private transient @MonotonicNonNull Cluster cluster;
    private transient @MonotonicNonNull ReactiveCollection collection;
    private transient @MonotonicNonNull Map<String, JsonObject> batch;
    private transient int bufferedElements;

    WriteFn(Write<T> spec) {
      this.config = checkStateNotNull(spec.connectionConfiguration());
      this.rowMutationInformationFn = checkStateNotNull(spec.rowMutationInformationFn());
      this.formatFunction = checkStateNotNull(spec.formatFunction());
      this.batchSize = spec.batchSize();
      this.maxConcurrency = spec.maxConcurrency();
    }

    @Setup
    public void setup() {
      Cluster connected = config.connect();
      cluster = connected;
      Bucket bucket = connected.bucket(checkStateNotNull(config.bucket()));
      // Opening a bucket is asynchronous; without this, the first upserts can time out with
      // BUCKET_OPEN_IN_PROGRESS on a freshly started worker.
      bucket.waitUntilReady(BUCKET_READY_TIMEOUT);
      collection = bucket.scope(config.scope()).collection(config.collection()).reactive();
    }

    @StartBundle
    public void startBundle() {
      batch = new LinkedHashMap<>();
      bufferedElements = 0;
    }

    @ProcessElement
    public void processElement(@Element T element) {
      Map<String, JsonObject> buffer = checkStateNotNull(batch);
      RowMutationInformation mutation =
          checkArgumentNotNull(
              rowMutationInformationFn.apply(element),
              "withRowMutationInformationFn() returned null");
      checkArgument(
          mutation.getMutationType() == RowMutationInformation.MutationType.UPSERT,
          "Only UPSERT mutations are supported");
      JsonObject document =
          checkArgumentNotNull(formatFunction.apply(element), "withFormatFunction() returned null");
      buffer.put(mutation.getDocumentId(), document);
      // Count input elements, not distinct IDs, to preserve the configured batch-size threshold.
      if (++bufferedElements >= batchSize) {
        flush(buffer);
      }
    }

    @FinishBundle
    public void finishBundle() {
      flush(checkStateNotNull(batch));
    }

    @Teardown
    public void teardown() {
      if (cluster != null) {
        cluster.disconnect();
      }
    }

    // The first failed upsert fails the bundle and the runner retries it. Repeating the same
    // ID/content upsert does not add a document; competing writes may still change the final
    // content.
    private void flush(Map<String, JsonObject> buffer) {
      if (buffer.isEmpty()) {
        return;
      }
      ReactiveCollection target = checkStateNotNull(collection);
      Flux.fromIterable(buffer.entrySet())
          .flatMap(entry -> target.upsert(entry.getKey(), entry.getValue()), maxConcurrency)
          .then()
          .block();
      buffer.clear();
      bufferedElements = 0;
    }
  }
}
