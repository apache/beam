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
package org.apache.beam.sdk.loadtests;

import static com.google.common.base.Preconditions.checkArgument;

import java.io.IOException;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.loadtests.SyntheticRowGenerator.RowPool;
import org.apache.beam.sdk.loadtests.SyntheticRowGenerator.SchemaProfile;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.JsonToRow;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

/**
 * Load test for Beam {@link Row} operations: {@link JsonToRow} conversion and {@link RowCoder}
 * serialization/deserialization across shuffle boundaries for representative schemas.
 *
 * <p>Uses {@link org.apache.beam.sdk.io.synthetic.SyntheticBoundedSource} (via {@link
 * LoadTest#readFromSource}) and a pre-built pool of deterministic {@link Row} / JSON records
 * ({@link SyntheticRowGenerator}) so worker CPU is dominated by {@link JsonToRow} and {@link
 * RowCoder} rather than synthetic data generation.
 *
 * <p>To run it manually, use the following command:
 *
 * <pre>
 *    ./gradlew :sdks:java:testing:load-tests:run \
 *      -PloadTest.mainClass="org.apache.beam.sdk.loadtests.RowLoadTest" \
 *      -PloadTest.args='
 *        --operation=JSON_TO_ROW_AND_CODER
 *        --schemaProfile=FLAT
 *        --sourceOptions={"numRecords":1000000,"keySizeBytes":8,"valueSizeBytes":0,"forceNumInitialBundles":100}'
 * </pre>
 */
public class RowLoadTest extends LoadTest<RowLoadTest.Options> {

  private static final String METRICS_NAMESPACE = "row";

  /** Row workload mode to execute. */
  public enum Operation {
    /**
     * Converts pre-built JSON strings into {@link Row}s using {@link JsonToRow}, then shuffles the
     * resulting {@link Row}s through {@link GroupByKey} using {@link RowCoder} and iterates all
     * decoded {@link Row}s.
     */
    JSON_TO_ROW_AND_CODER,
    /** Converts pre-built JSON strings into {@link Row}s using {@link JsonToRow}. */
    JSON_TO_ROW,
    /**
     * Shuffles keyed {@link Row}s through {@link GroupByKey} using {@link RowCoder} and iterates
     * all decoded {@link Row}s.
     */
    ROW_CODER
  }

  /** Pipeline options specific to {@link RowLoadTest}. */
  public interface Options extends LoadTestOptions {

    @Description(
        "Row workload operation to benchmark: JSON_TO_ROW_AND_CODER, JSON_TO_ROW, or ROW_CODER.")
    @Default.Enum("JSON_TO_ROW_AND_CODER")
    Operation getOperation();

    void setOperation(Operation operation);

    @Description("Representative Row schema profile: FLAT, NESTED, or WIDE.")
    @Default.Enum("FLAT")
    SchemaProfile getSchemaProfile();

    void setSchemaProfile(SchemaProfile schemaProfile);

    @Description("Target length in bytes of the string payload field in generated rows.")
    @Default.Integer(128)
    Integer getPayloadSizeBytes();

    void setPayloadSizeBytes(Integer payloadSizeBytes);

    @Description(
        "Whether to use JsonToRow.withExceptionReporting().withExtendedErrorInfo() instead of "
            + "JsonToRow.withSchema() for JSON_TO_ROW_AND_CODER or JSON_TO_ROW.")
    @Default.Boolean(false)
    Boolean getWithExceptionReporting();

    void setWithExceptionReporting(Boolean withExceptionReporting);

    @Description(
        "Number of distinct keys used for GroupByKey shuffling for JSON_TO_ROW_AND_CODER or"
            + " ROW_CODER.")
    @Default.Integer(10000)
    Integer getNumKeys();

    void setNumKeys(Integer numKeys);

    @Description(
        "Number of iterations over grouped Row iterables for JSON_TO_ROW_AND_CODER or ROW_CODER.")
    @Default.Integer(1)
    Integer getIterations();

    void setIterations(Integer iterations);
  }

  RowLoadTest(String[] args) throws IOException {
    super(args, Options.class, METRICS_NAMESPACE);
  }

  @Override
  void loadTest() {
    checkArgument(
        options.getPayloadSizeBytes() >= 0,
        "payloadSizeBytes must be non-negative, got %s",
        options.getPayloadSizeBytes());
    checkArgument(
        options.getNumKeys() > 0, "numKeys must be positive, got %s", options.getNumKeys());
    checkArgument(
        options.getIterations() > 0,
        "iterations must be positive, got %s",
        options.getIterations());

    SchemaProfile profile = options.getSchemaProfile();
    Schema schema = SyntheticRowGenerator.schemaFor(profile);
    int payloadSizeBytes = options.getPayloadSizeBytes();

    sourceOptions.setHashFunctionFactory(SimpleHashFunction::new);

    PCollection<KV<byte[], byte[]>> input =
        pipeline
            .apply("Read input", readFromSource(sourceOptions))
            .apply(
                "Collect start time metrics",
                ParDo.of(new BundleTimeMonitor<>(METRICS_NAMESPACE, "runtime")));

    input = applyWindowing(input);

    switch (options.getOperation()) {
      case JSON_TO_ROW_AND_CODER:
        runJsonToRowAndCoder(input, profile, schema, payloadSizeBytes);
        break;
      case JSON_TO_ROW:
        runJsonToRow(input, profile, schema, payloadSizeBytes);
        break;
      case ROW_CODER:
        runRowCoder(input, profile, schema, payloadSizeBytes);
        break;
      default:
        throw new IllegalArgumentException("Unsupported operation: " + options.getOperation());
    }
  }

  private PCollection<Row> applyJsonToRow(
      PCollection<KV<byte[], byte[]>> input,
      SchemaProfile profile,
      Schema schema,
      int payloadSizeBytes) {
    PCollection<String> jsonStrings =
        input.apply(
            "Generate JSON strings",
            ParDo.of(new GenerateJsonFn(profile, payloadSizeBytes, METRICS_NAMESPACE)));

    if (Boolean.TRUE.equals(options.getWithExceptionReporting())) {
      JsonToRow.ParseResult parseResult =
          jsonStrings.apply(
              "JsonToRow with exception reporting",
              JsonToRow.withExceptionReporting(schema).withExtendedErrorInfo());
      parseResult
          .getFailedToParseLines()
          .apply("Fail on parse errors", ParDo.of(new FailOnParseErrorFn()));
      return parseResult.getResults();
    } else {
      return jsonStrings.apply("JsonToRow", JsonToRow.withSchema(schema));
    }
  }

  private void runJsonToRowAndCoder(
      PCollection<KV<byte[], byte[]>> input,
      SchemaProfile profile,
      Schema schema,
      int payloadSizeBytes) {
    applyJsonToRow(input, profile, schema, payloadSizeBytes)
        .apply("Assign shuffle keys", ParDo.of(new AssignKeyFn(options.getNumKeys())))
        .setCoder(KvCoder.of(VarIntCoder.of(), RowCoder.of(schema)))
        .apply("Group by key (RowCoder)", GroupByKey.create())
        .apply(
            "Consume grouped rows",
            ParDo.of(new ConsumeGroupedRowsFn(profile, options.getIterations())))
        .apply(
            "Collect end time metrics",
            ParDo.of(new BundleTimeMonitor<>(METRICS_NAMESPACE, "runtime")));
  }

  private void runJsonToRow(
      PCollection<KV<byte[], byte[]>> input,
      SchemaProfile profile,
      Schema schema,
      int payloadSizeBytes) {
    applyJsonToRow(input, profile, schema, payloadSizeBytes)
        .apply("Consume rows", ParDo.of(new ConsumeRowFn(profile)))
        .apply(
            "Collect end time metrics",
            ParDo.of(new BundleTimeMonitor<>(METRICS_NAMESPACE, "runtime")));
  }

  private void runRowCoder(
      PCollection<KV<byte[], byte[]>> input,
      SchemaProfile profile,
      Schema schema,
      int payloadSizeBytes) {
    input
        .apply(
            "Generate keyed rows",
            ParDo.of(
                new GenerateKeyedRowFn(
                    profile, payloadSizeBytes, options.getNumKeys(), METRICS_NAMESPACE)))
        .setCoder(KvCoder.of(VarIntCoder.of(), RowCoder.of(schema)))
        .apply("Group by key (RowCoder)", GroupByKey.create())
        .apply(
            "Consume grouped rows",
            ParDo.of(new ConsumeGroupedRowsFn(profile, options.getIterations())))
        .apply(
            "Collect end time metrics",
            ParDo.of(new BundleTimeMonitor<>(METRICS_NAMESPACE, "runtime")));
  }

  private static long hashKeyBytes(byte[] bytes) {
    long h = 0x9E3779B97F4A7C15L;
    int len = Math.min(bytes.length, 8);
    for (int i = 0; i < len; i++) {
      h = (h * 31L) + (bytes[i] & 0xFFL);
    }
    return h;
  }

  private static class GenerateJsonFn extends DoFn<KV<byte[], byte[]>, String> {
    private final SchemaProfile profile;
    private final int payloadSizeBytes;
    private final Counter totalBytes;
    private transient @Nullable RowPool pool;
    private transient long bundleBytes;

    GenerateJsonFn(SchemaProfile profile, int payloadSizeBytes, String metricsNamespace) {
      this.profile = profile;
      this.payloadSizeBytes = payloadSizeBytes;
      this.totalBytes = Metrics.counter(metricsNamespace, "totalBytes.count");
    }

    @Setup
    public void setup() {
      this.pool = SyntheticRowGenerator.getPool(profile, payloadSizeBytes);
    }

    @StartBundle
    public void startBundle() {
      this.bundleBytes = 0L;
    }

    @ProcessElement
    public void processElement(@Element KV<byte[], byte[]> element, OutputReceiver<String> out) {
      RowPool localPool = this.pool;
      if (localPool == null) {
        localPool = SyntheticRowGenerator.getPool(profile, payloadSizeBytes);
        this.pool = localPool;
      }
      int poolIdx = SyntheticRowGenerator.poolIndex(hashKeyBytes(element.getKey()));
      bundleBytes += localPool.jsonByteSizes[poolIdx];
      out.output(localPool.jsonStrings[poolIdx]);
    }

    @FinishBundle
    public void finishBundle() {
      if (bundleBytes > 0L) {
        totalBytes.inc(bundleBytes);
      }
    }
  }

  private static class GenerateKeyedRowFn extends DoFn<KV<byte[], byte[]>, KV<Integer, Row>> {
    private final SchemaProfile profile;
    private final int payloadSizeBytes;
    private final int numKeys;
    private final Counter totalBytes;
    private transient @Nullable RowPool pool;
    private transient long bundleBytes;

    GenerateKeyedRowFn(
        SchemaProfile profile, int payloadSizeBytes, int numKeys, String metricsNamespace) {
      this.profile = profile;
      this.payloadSizeBytes = payloadSizeBytes;
      this.numKeys = numKeys;
      this.totalBytes = Metrics.counter(metricsNamespace, "totalBytes.count");
    }

    @Setup
    public void setup() {
      this.pool = SyntheticRowGenerator.getPool(profile, payloadSizeBytes);
    }

    @StartBundle
    public void startBundle() {
      this.bundleBytes = 0L;
    }

    @ProcessElement
    public void processElement(
        @Element KV<byte[], byte[]> element, OutputReceiver<KV<Integer, Row>> out) {
      RowPool localPool = this.pool;
      if (localPool == null) {
        localPool = SyntheticRowGenerator.getPool(profile, payloadSizeBytes);
        this.pool = localPool;
      }
      long h = hashKeyBytes(element.getKey());
      int poolIdx = SyntheticRowGenerator.poolIndex(h);
      int key = (int) Math.floorMod(h, numKeys);
      bundleBytes += Integer.BYTES + localPool.encodedRowByteSizes[poolIdx];
      out.output(KV.of(key, localPool.rows[poolIdx]));
    }

    @FinishBundle
    public void finishBundle() {
      if (bundleBytes > 0L) {
        totalBytes.inc(bundleBytes);
      }
    }
  }

  private static class AssignKeyFn extends DoFn<Row, KV<Integer, Row>> {
    private final int numKeys;
    private transient int nextKey;

    AssignKeyFn(int numKeys) {
      this.numKeys = numKeys;
    }

    @StartBundle
    public void startBundle() {
      this.nextKey = ThreadLocalRandom.current().nextInt(numKeys);
    }

    @ProcessElement
    public void processElement(@Element Row row, OutputReceiver<KV<Integer, Row>> out) {
      int key = nextKey;
      nextKey = (key + 1) == numKeys ? 0 : (key + 1);
      out.output(KV.of(key, row));
    }
  }

  private static class ConsumeRowFn extends DoFn<Row, Long> {
    private final SchemaProfile profile;
    private transient long checksum;
    private transient long bundleCount;
    private transient @Nullable Instant lastTimestamp;
    private transient @Nullable BoundedWindow lastWindow;

    ConsumeRowFn(SchemaProfile profile) {
      this.profile = profile;
    }

    @StartBundle
    public void startBundle() {
      checksum = 0L;
      bundleCount = 0L;
      lastTimestamp = null;
      lastWindow = null;
    }

    @ProcessElement
    public void processElement(
        @Element Row row, @Timestamp Instant timestamp, BoundedWindow window) {
      checksum ^= SyntheticRowGenerator.checksumRow(row, profile);
      bundleCount++;
      lastTimestamp = timestamp;
      lastWindow = window;
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext context) {
      if (bundleCount > 0L && lastTimestamp != null && lastWindow != null) {
        context.output(checksum ^ bundleCount, lastTimestamp, lastWindow);
      }
    }
  }

  private static class ConsumeGroupedRowsFn extends DoFn<KV<Integer, Iterable<Row>>, Long> {
    private final SchemaProfile profile;
    private final int iterations;

    ConsumeGroupedRowsFn(SchemaProfile profile, int iterations) {
      this.profile = profile;
      this.iterations = iterations;
    }

    @ProcessElement
    public void processElement(
        @Element KV<Integer, Iterable<Row>> element, OutputReceiver<Long> out) {
      long checksum = element.getKey();
      long count = 0L;
      Iterable<Row> rows = element.getValue();
      for (int iter = 0; iter < iterations; iter++) {
        for (Row row : rows) {
          checksum ^= SyntheticRowGenerator.checksumRow(row, profile);
          count++;
        }
      }
      out.output(checksum ^ count);
    }
  }

  private static class FailOnParseErrorFn extends DoFn<Row, Void> {
    @ProcessElement
    public void processElement(@Element Row errorRow) {
      throw new IllegalStateException("Unexpected JsonToRow parse error: " + errorRow);
    }
  }

  public static void main(String[] args) throws IOException {
    new RowLoadTest(args).run();
  }
}
