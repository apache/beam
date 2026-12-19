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
import java.nio.charset.StandardCharsets;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.loadtests.SyntheticRowGenerator.RowPool;
import org.apache.beam.sdk.loadtests.SyntheticRowGenerator.SchemaProfile;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testutils.metrics.ByteMonitor;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.util.ShardedKey;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;

/**
 * Load test for {@link GroupIntoBatches} operation.
 *
 * <p>Measures {@link GroupIntoBatches} performance across element-count batching, byte-size
 * batching, {@code withMaxBufferingDuration}, {@code withShardedKey} (runner-determined
 * auto-sharding on Dataflow Streaming Engine), and both raw {@code byte[]} and {@link Row} values.
 *
 * <p>To run it manually, use the following command:
 *
 * <pre>
 *    ./gradlew :sdks:java:testing:load-tests:run \
 *      -PloadTest.mainClass="org.apache.beam.sdk.loadtests.GroupIntoBatchesLoadTest" \
 *      -PloadTest.args='
 *        --streaming=true
 *        --valueType=ROW
 *        --schemaProfile=FLAT
 *        --withShardedKey=true
 *        --numKeys=1
 *        --batchSize=500000
 *        --batchSizeBytes=1073741824
 *        --maxBufferingDurationSec=30
 *        --sourceOptions={"numRecords":1000000,"keySizeBytes":8,"valueSizeBytes":0}'
 * </pre>
 */
public class GroupIntoBatchesLoadTest extends LoadTest<GroupIntoBatchesLoadTest.Options> {

  private static final String METRICS_NAMESPACE = "gib";

  /** Element value type buffered inside {@link GroupIntoBatches}. */
  public enum ValueType {
    /** Raw {@code byte[]} values produced by the synthetic source. */
    BYTES,
    /** Representative Beam {@link Row} values encoded with {@link RowCoder}. */
    ROW
  }

  /** Pipeline options specific to {@link GroupIntoBatchesLoadTest}. */
  public interface Options extends LoadTestOptions {

    @Description(
        "Maximum number of elements per batch. Values <= 0 disable the element-count limit.")
    @Default.Long(10000L)
    Long getBatchSize();

    void setBatchSize(Long batchSize);

    @Description("Maximum byte size per batch. Values <= 0 disable the byte-size limit.")
    @Default.Long(0L)
    Long getBatchSizeBytes();

    void setBatchSizeBytes(Long batchSizeBytes);

    @Description(
        "Maximum buffering duration in seconds before flushing an incomplete batch. "
            + "Values <= 0 disable the buffering duration limit.")
    @Default.Long(30L)
    Long getMaxBufferingDurationSec();

    void setMaxBufferingDurationSec(Long maxBufferingDurationSec);

    @Description("Whether to enable GroupIntoBatches.withShardedKey() auto-sharding.")
    @Default.Boolean(false)
    Boolean getWithShardedKey();

    void setWithShardedKey(Boolean withShardedKey);

    @Description("Number of distinct String keys to distribute elements across.")
    @Default.Integer(1000)
    Integer getNumKeys();

    void setNumKeys(Integer numKeys);

    @Description("Value type buffered in GroupIntoBatches: BYTES or ROW.")
    @Default.Enum("BYTES")
    ValueType getValueType();

    void setValueType(ValueType valueType);

    @Description("Representative Row schema profile when valueType=ROW: FLAT, NESTED, or WIDE.")
    @Default.Enum("FLAT")
    SchemaProfile getSchemaProfile();

    void setSchemaProfile(SchemaProfile schemaProfile);

    @Description("Target length in bytes of the string payload field when valueType=ROW.")
    @Default.Integer(128)
    Integer getPayloadSizeBytes();

    void setPayloadSizeBytes(Integer payloadSizeBytes);
  }

  GroupIntoBatchesLoadTest(String[] args) throws IOException {
    super(args, Options.class, METRICS_NAMESPACE);
  }

  @Override
  void loadTest() {
    long batchSize = options.getBatchSize();
    long batchSizeBytes = options.getBatchSizeBytes();
    long maxBufferingDurationSec = options.getMaxBufferingDurationSec();
    boolean withShardedKey = Boolean.TRUE.equals(options.getWithShardedKey());
    int numKeys = options.getNumKeys();

    checkArgument(
        batchSize > 0L || batchSizeBytes > 0L,
        "At least one of batchSize (%s) or batchSizeBytes (%s) must be positive",
        batchSize,
        batchSizeBytes);
    checkArgument(
        maxBufferingDurationSec >= 0L,
        "maxBufferingDurationSec must be non-negative, got %s",
        maxBufferingDurationSec);
    checkArgument(numKeys > 0, "numKeys must be positive, got %s", numKeys);
    checkArgument(
        options.getPayloadSizeBytes() >= 0,
        "payloadSizeBytes must be non-negative, got %s",
        options.getPayloadSizeBytes());

    sourceOptions.setHashFunctionFactory(SimpleHashFunction::new);

    PCollection<KV<byte[], byte[]>> input =
        pipeline
            .apply("Read input", readFromSource(sourceOptions))
            .apply(
                "Collect start time metrics",
                ParDo.of(new BundleTimeMonitor<>(METRICS_NAMESPACE, "runtime")));

    input = applyWindowing(input);

    switch (options.getValueType()) {
      case BYTES:
        runBytesLoadTest(
            input, batchSize, batchSizeBytes, maxBufferingDurationSec, withShardedKey, numKeys);
        break;
      case ROW:
        runRowLoadTest(
            input, batchSize, batchSizeBytes, maxBufferingDurationSec, withShardedKey, numKeys);
        break;
      default:
        throw new IllegalArgumentException("Unsupported valueType: " + options.getValueType());
    }
  }

  private void runBytesLoadTest(
      PCollection<KV<byte[], byte[]>> input,
      long batchSize,
      long batchSizeBytes,
      long maxBufferingDurationSec,
      boolean withShardedKey,
      int numKeys) {
    PCollection<KV<String, byte[]>> keyed =
        input
            .apply(
                "Total bytes monitor",
                ParDo.of(new ByteMonitor(METRICS_NAMESPACE, "totalBytes.count")))
            .apply("Assign string keys", ParDo.of(new AssignStringKeyBytesFn(numKeys)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), ByteArrayCoder.of()));

    GroupIntoBatches<String, byte[]> gib =
        createGroupIntoBatches(batchSize, batchSizeBytes, maxBufferingDurationSec);

    PCollection<Long> consumed;
    if (withShardedKey) {
      consumed =
          keyed
              .apply("Group into batches (sharded)", gib.withShardedKey())
              .setCoder(
                  KvCoder.of(
                      ShardedKey.Coder.of(StringUtf8Coder.of()),
                      IterableCoder.of(ByteArrayCoder.of())))
              .apply("Consume batches", ParDo.of(new ConsumeByteBatchesFn<>()));
    } else {
      consumed =
          keyed
              .apply("Group into batches", gib)
              .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(ByteArrayCoder.of())))
              .apply("Consume batches", ParDo.of(new ConsumeByteBatchesFn<>()));
    }

    consumed.apply(
        "Collect end time metrics",
        ParDo.of(new BundleTimeMonitor<>(METRICS_NAMESPACE, "runtime")));
  }

  private void runRowLoadTest(
      PCollection<KV<byte[], byte[]>> input,
      long batchSize,
      long batchSizeBytes,
      long maxBufferingDurationSec,
      boolean withShardedKey,
      int numKeys) {
    SchemaProfile profile = options.getSchemaProfile();
    Schema schema = SyntheticRowGenerator.schemaFor(profile);
    Coder<Row> rowCoder = RowCoder.of(schema);

    PCollection<KV<String, Row>> keyedRows =
        input
            .apply(
                "Generate keyed rows",
                ParDo.of(
                    new GenerateKeyedRowFromBytesFn(
                        profile, options.getPayloadSizeBytes(), numKeys, METRICS_NAMESPACE)))
            .setCoder(KvCoder.of(StringUtf8Coder.of(), rowCoder));

    GroupIntoBatches<String, Row> gib =
        createGroupIntoBatches(batchSize, batchSizeBytes, maxBufferingDurationSec);

    PCollection<Long> consumed;
    if (withShardedKey) {
      consumed =
          keyedRows
              .apply("Group into batches (sharded)", gib.withShardedKey())
              .setCoder(
                  KvCoder.of(ShardedKey.Coder.of(StringUtf8Coder.of()), IterableCoder.of(rowCoder)))
              .apply("Consume row batches", ParDo.of(new ConsumeRowBatchesFn<>(profile)));
    } else {
      consumed =
          keyedRows
              .apply("Group into batches", gib)
              .setCoder(KvCoder.of(StringUtf8Coder.of(), IterableCoder.of(rowCoder)))
              .apply("Consume row batches", ParDo.of(new ConsumeRowBatchesFn<>(profile)));
    }

    consumed.apply(
        "Collect end time metrics",
        ParDo.of(new BundleTimeMonitor<>(METRICS_NAMESPACE, "runtime")));
  }

  private static <V> GroupIntoBatches<String, V> createGroupIntoBatches(
      long batchSize, long batchSizeBytes, long maxBufferingDurationSec) {
    GroupIntoBatches<String, V> gib;
    if (batchSize > 0L) {
      gib = GroupIntoBatches.ofSize(batchSize);
      if (batchSizeBytes > 0L) {
        gib = gib.withByteSize(batchSizeBytes);
      }
    } else {
      gib = GroupIntoBatches.ofByteSize(batchSizeBytes);
    }
    if (maxBufferingDurationSec > 0L) {
      gib = gib.withMaxBufferingDuration(Duration.standardSeconds(maxBufferingDurationSec));
    }
    return gib;
  }

  private static long hashBytes(byte[] bytes) {
    long h = 0x9E3779B97F4A7C15L;
    int len = Math.min(bytes.length, 8);
    for (int i = 0; i < len; i++) {
      h = (h * 31L) + (bytes[i] & 0xFFL);
    }
    return h;
  }

  private static String[] buildKeys(int numKeys) {
    String[] keys = new String[numKeys];
    for (int i = 0; i < numKeys; i++) {
      keys[i] = "key-" + i;
    }
    return keys;
  }

  private static class AssignStringKeyBytesFn extends DoFn<KV<byte[], byte[]>, KV<String, byte[]>> {
    private final int numKeys;
    private transient String @Nullable [] keys;

    AssignStringKeyBytesFn(int numKeys) {
      this.numKeys = numKeys;
    }

    @Setup
    public void setup() {
      this.keys = buildKeys(numKeys);
    }

    @ProcessElement
    public void processElement(
        @Element KV<byte[], byte[]> element, OutputReceiver<KV<String, byte[]>> out) {
      String[] localKeys = this.keys;
      if (localKeys == null) {
        localKeys = buildKeys(numKeys);
        this.keys = localKeys;
      }
      String key =
          numKeys == 1
              ? localKeys[0]
              : localKeys[(int) Math.floorMod(hashBytes(element.getKey()), numKeys)];
      out.output(KV.of(key, element.getValue()));
    }
  }

  private static class GenerateKeyedRowFromBytesFn
      extends DoFn<KV<byte[], byte[]>, KV<String, Row>> {
    private final SchemaProfile profile;
    private final int payloadSizeBytes;
    private final int numKeys;
    private final Counter totalBytes;
    private transient @Nullable RowPool pool;
    private transient String @Nullable [] keys;
    private transient int @Nullable [] keyByteSizes;
    private transient long bundleBytes;

    GenerateKeyedRowFromBytesFn(
        SchemaProfile profile, int payloadSizeBytes, int numKeys, String metricsNamespace) {
      this.profile = profile;
      this.payloadSizeBytes = payloadSizeBytes;
      this.numKeys = numKeys;
      this.totalBytes = Metrics.counter(metricsNamespace, "totalBytes.count");
    }

    @Setup
    public void setup() {
      initTransient();
    }

    private void initTransient() {
      this.pool = SyntheticRowGenerator.getPool(profile, payloadSizeBytes);
      String[] builtKeys = buildKeys(numKeys);
      int[] builtKeySizes = new int[numKeys];
      for (int i = 0; i < numKeys; i++) {
        builtKeySizes[i] = builtKeys[i].getBytes(StandardCharsets.UTF_8).length;
      }
      this.keys = builtKeys;
      this.keyByteSizes = builtKeySizes;
    }

    @StartBundle
    public void startBundle() {
      this.bundleBytes = 0L;
    }

    @ProcessElement
    public void processElement(
        @Element KV<byte[], byte[]> element, OutputReceiver<KV<String, Row>> out) {
      RowPool localPool = this.pool;
      String[] localKeys = this.keys;
      int[] localKeySizes = this.keyByteSizes;
      if (localPool == null || localKeys == null || localKeySizes == null) {
        initTransient();
        localPool = this.pool;
        localKeys = this.keys;
        localKeySizes = this.keyByteSizes;
      }
      long h = hashBytes(element.getKey());
      int keyIdx = numKeys == 1 ? 0 : (int) Math.floorMod(h, numKeys);
      int poolIdx = SyntheticRowGenerator.poolIndex(h);
      if (localPool != null && localKeys != null && localKeySizes != null) {
        bundleBytes += localKeySizes[keyIdx] + localPool.encodedRowByteSizes[poolIdx];
        out.output(KV.of(localKeys[keyIdx], localPool.rows[poolIdx]));
      }
    }

    @FinishBundle
    public void finishBundle() {
      if (bundleBytes > 0L) {
        totalBytes.inc(bundleBytes);
      }
    }
  }

  private static class ConsumeByteBatchesFn<K> extends DoFn<KV<K, Iterable<byte[]>>, Long> {
    @ProcessElement
    public void processElement(@Element KV<K, Iterable<byte[]>> element, OutputReceiver<Long> out) {
      long count = 0L;
      long checksum = 0L;
      for (byte[] value : element.getValue()) {
        count++;
        checksum ^= value.length;
        if (value.length > 0) {
          checksum ^= value[0];
        }
      }
      out.output(checksum ^ count);
    }
  }

  private static class ConsumeRowBatchesFn<K> extends DoFn<KV<K, Iterable<Row>>, Long> {
    private final SchemaProfile profile;

    ConsumeRowBatchesFn(SchemaProfile profile) {
      this.profile = profile;
    }

    @ProcessElement
    public void processElement(@Element KV<K, Iterable<Row>> element, OutputReceiver<Long> out) {
      long count = 0L;
      long checksum = 0L;
      for (Row row : element.getValue()) {
        count++;
        checksum ^= SyntheticRowGenerator.checksumRow(row, profile);
      }
      out.output(checksum ^ count);
    }
  }

  public static void main(String[] args) throws IOException {
    new GroupIntoBatchesLoadTest(args).run();
  }
}
