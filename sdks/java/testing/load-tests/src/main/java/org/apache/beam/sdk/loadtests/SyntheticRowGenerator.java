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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.utils.JsonUtils;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.joda.time.ReadableDateTime;

/**
 * Generates deterministic, immutable pools of representative {@link Row} objects and corresponding
 * JSON strings for {@link RowLoadTest} and {@link GroupIntoBatchesLoadTest}.
 *
 * <p>Pre-building a fixed pool per JVM avoids spending worker CPU on JSON serialization or {@link
 * Row} construction inside the hot loop, keeping measured runtime focused on the transforms under
 * test ({@code JsonToRow}, {@code RowCoder}, and {@code GroupIntoBatches}).
 */
final class SyntheticRowGenerator {

  static final int POOL_SIZE = 4096;
  static final int POOL_MASK = POOL_SIZE - 1;
  private static final long BASE_EPOCH_MILLIS = 1765302767000L; // 2025-12-09T17:52:47Z
  private static final int WIDE_FIELD_COUNT = 80;

  private static final String[] EVENT_TYPES = {
    "click", "view", "purchase", "refund", "signup", "login", "logout", "search"
  };
  private static final String[] REGIONS = {"us-central1", "us-east1", "europe-west1", "asia-east1"};
  private static final String[] TAG_WORDS = {
    "alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"
  };

  /** Representative Beam {@link Schema} profiles supported by both JsonToRow and RowCoder. */
  public enum SchemaProfile {
    /**
     * Non-nullable flat event schema modeled after Kafka-to-Iceberg event records ({@code INT64},
     * {@code STRING}, {@code DOUBLE}, {@code DATETIME}). Exercises the non-nullable unrolled {@code
     * RowCoderGenerator} fast path and RFC 3339 timestamp / fast double parsing in {@code
     * JsonToRow}.
     */
    FLAT,
    /**
     * Complex composite schema with nullable fields, primitives, {@code DECIMAL}, {@code DATETIME},
     * SQL logical types ({@code DATE}, {@code TIME}, {@code DATETIME}), {@code ARRAY<STRING>},
     * {@code MAP<STRING, INT64>}, and a nested {@code ROW}.
     */
    NESTED,
    /**
     * Wide 80-field schema crossing {@code RowCoderGenerator}'s 64-field unrolled threshold into
     * the chunked multi-method tier, with mixed primitive, timestamp, and nullable fields.
     */
    WIDE
  }

  private static final Schema FLAT_SCHEMA =
      Schema.builder()
          .addInt64Field("event_id")
          .addStringField("user_id")
          .addStringField("event_type")
          .addDoubleField("amount")
          .addStringField("payload")
          .addDateTimeField("event_time")
          .build();

  private static final Schema NESTED_CONTEXT_SCHEMA =
      Schema.builder()
          .addStringField("region")
          .addInt64Field("latency_ms")
          .addNullableStringField("error_code")
          .build();

  private static final Schema NESTED_SCHEMA =
      Schema.builder()
          .addInt64Field("event_id")
          .addStringField("user_id")
          .addInt32Field("count")
          .addDoubleField("score")
          .addBooleanField("active")
          .addDecimalField("amount")
          .addDateTimeField("event_time")
          .addLogicalTypeField("event_date", SqlTypes.DATE)
          .addLogicalTypeField("event_local_time", SqlTypes.TIME)
          .addLogicalTypeField("event_local_datetime", SqlTypes.DATETIME)
          .addNullableStringField("optional_note")
          .addNullableInt64Field("optional_parent_id")
          .addArrayField("tags", FieldType.STRING)
          .addMapField("metrics", FieldType.STRING, FieldType.INT64)
          .addRowField("context", NESTED_CONTEXT_SCHEMA)
          .build();

  private static final Schema WIDE_SCHEMA = buildWideSchema();

  private static final ConcurrentHashMap<PoolKey, RowPool> POOL_CACHE = new ConcurrentHashMap<>();

  private SyntheticRowGenerator() {}

  private static Schema buildWideSchema() {
    Schema.Builder builder = Schema.builder();
    for (int i = 0; i < WIDE_FIELD_COUNT; i++) {
      boolean nullable = (i % 4 == 3);
      FieldType type;
      switch (i % 6) {
        case 0:
          type = FieldType.INT64;
          break;
        case 1:
          type = FieldType.STRING;
          break;
        case 2:
          type = FieldType.DOUBLE;
          break;
        case 3:
          type = FieldType.INT32;
          break;
        case 4:
          type = FieldType.BOOLEAN;
          break;
        default:
          type = FieldType.DATETIME;
          break;
      }
      if (nullable) {
        type = type.withNullable(true);
      }
      builder.addField("f_" + i, type);
    }
    return builder.build();
  }

  static Schema schemaFor(SchemaProfile profile) {
    switch (profile) {
      case FLAT:
        return FLAT_SCHEMA;
      case NESTED:
        return NESTED_SCHEMA;
      case WIDE:
        return WIDE_SCHEMA;
      default:
        throw new IllegalArgumentException("Unsupported schema profile: " + profile);
    }
  }

  static RowPool getPool(SchemaProfile profile, int payloadSizeBytes) {
    return POOL_CACHE.computeIfAbsent(
        new PoolKey(profile, payloadSizeBytes), k -> buildPool(k.profile, k.payloadSizeBytes));
  }

  static int poolIndex(long recordIndex) {
    // Fibonacci hashing mixes sequential indices uniformly across the power-of-two pool.
    return (int) ((recordIndex * 0x9E3779B97F4A7C15L) >>> (64 - 12)) & POOL_MASK;
  }

  /** Reads representative fields from a decoded {@link Row} to prevent dead-code elimination. */
  static long checksumRow(Row row, SchemaProfile profile) {
    switch (profile) {
      case FLAT:
        {
          @Nullable Long id = row.getInt64(0);
          @Nullable String user = row.getString(1);
          @Nullable Double amount = row.getDouble(3);
          @Nullable String payload = row.getString(4);
          @Nullable ReadableDateTime ts = row.getDateTime(5);
          return (id != null ? id : 0L)
              ^ (user != null ? user.length() : 0L)
              ^ (amount != null ? Double.doubleToRawLongBits(amount) : 0L)
              ^ (payload != null ? payload.length() : 0L)
              ^ (ts != null ? ts.getMillis() : 0L);
        }
      case NESTED:
        {
          @Nullable Long id = row.getInt64(0);
          @Nullable Integer count = row.getInt32(2);
          @Nullable Double score = row.getDouble(3);
          @Nullable String optNote = row.getString(10);
          @Nullable Collection<String> tags = row.getArray(12);
          @Nullable Map<String, Long> metrics = row.getMap(13);
          @Nullable Row context = row.getRow(14);
          @Nullable Long contextLatency = context != null ? context.getInt64(1) : null;
          return (id != null ? id : 0L)
              ^ (count != null ? count : 0L)
              ^ (score != null ? Double.doubleToRawLongBits(score) : 0L)
              ^ (optNote != null ? optNote.length() : 0L)
              ^ (tags != null ? tags.size() : 0L)
              ^ (metrics != null ? metrics.size() : 0L)
              ^ (contextLatency != null ? contextLatency : 0L);
        }
      case WIDE:
        {
          @Nullable Long acc = row.getInt64(0);
          @Nullable String s = row.getString(1);
          @Nullable Double d = row.getDouble(2);
          @Nullable String midStr = row.getString(37);
          @Nullable Long lastLong = row.getInt64(78);
          return (acc != null ? acc : 0L)
              ^ (s != null ? s.length() : 0L)
              ^ (d != null ? Double.doubleToRawLongBits(d) : 0L)
              ^ (midStr != null ? midStr.length() : 0L)
              ^ (lastLong != null ? lastLong : 0L);
        }
      default:
        throw new IllegalArgumentException("Unsupported schema profile: " + profile);
    }
  }

  private static RowPool buildPool(SchemaProfile profile, int payloadSizeBytes) {
    Schema schema = schemaFor(profile);
    Row[] rows = new Row[POOL_SIZE];
    String[] jsonStrings = new String[POOL_SIZE];
    int[] jsonByteSizes = new int[POOL_SIZE];
    int[] encodedRowByteSizes = new int[POOL_SIZE];

    SimpleFunction<Row, String> rowToJson = JsonUtils.getRowToJsonStringsFunction(schema);
    Coder<Row> rowCoder = RowCoder.of(schema);

    for (int i = 0; i < POOL_SIZE; i++) {
      Row row = buildSampleRow(profile, schema, i, payloadSizeBytes);
      rows[i] = row;

      String json = rowToJson.apply(row);
      jsonStrings[i] = json;
      jsonByteSizes[i] = json.getBytes(StandardCharsets.UTF_8).length;

      try {
        encodedRowByteSizes[i] = CoderUtils.encodeToByteArray(rowCoder, row).length;
      } catch (IOException e) {
        throw new RuntimeException("Failed to encode sample Row for size calculation", e);
      }
    }

    return new RowPool(rows, jsonStrings, jsonByteSizes, encodedRowByteSizes);
  }

  private static Row buildSampleRow(
      SchemaProfile profile, Schema schema, int idx, int payloadSizeBytes) {
    switch (profile) {
      case FLAT:
        {
          long eventId = 1_000_000L + idx;
          String userId = "user-" + (idx % 1000);
          String eventType = EVENT_TYPES[idx % EVENT_TYPES.length];
          double amount = ((idx * 37) % 100000) / 100.0;
          String payload = buildPayload(idx, payloadSizeBytes);
          Instant eventTime = Instant.ofEpochMilli(BASE_EPOCH_MILLIS + (idx * 137L));
          return Row.withSchema(schema)
              .addValues(eventId, userId, eventType, amount, payload, eventTime)
              .build();
        }
      case NESTED:
        {
          long eventId = 1_000_000L + idx;
          String userId = "user-" + (idx % 1000);
          int count = (idx % 500) + 1;
          double score = ((idx * 19) % 10000) / 100.0;
          boolean active = (idx & 1) == 0;
          BigDecimal amount = BigDecimal.valueOf((idx * 123L) % 1000000L, 2);
          Instant eventTime = Instant.ofEpochMilli(BASE_EPOCH_MILLIS + (idx * 137L));
          LocalDate eventDate = LocalDate.ofEpochDay(20400L + (idx % 365));
          LocalTime eventLocalTime = LocalTime.ofSecondOfDay((idx * 43) % 86400);
          LocalDateTime eventLocalDateTime = LocalDateTime.of(eventDate, eventLocalTime);
          @Nullable String optionalNote =
              (idx % 2 == 0) ? buildPayload(idx, payloadSizeBytes) : null;
          @Nullable Long optionalParentId = (idx % 3 == 0) ? (500_000L + idx) : null;
          ImmutableList<String> tags =
              ImmutableList.of(
                  TAG_WORDS[idx % TAG_WORDS.length],
                  TAG_WORDS[(idx + 1) % TAG_WORDS.length],
                  TAG_WORDS[(idx + 2) % TAG_WORDS.length],
                  "tag-" + (idx % 64));
          ImmutableMap<String, Long> metrics =
              ImmutableMap.of(
                  "cpu_ms", (long) (idx % 250),
                  "mem_kb", (long) (1024 + (idx % 4096)),
                  "io_ops", (long) (idx % 32));
          Row context =
              Row.withSchema(NESTED_CONTEXT_SCHEMA)
                  .addValue(REGIONS[idx % REGIONS.length])
                  .addValue((long) (10 + (idx % 500)))
                  .addValue((idx % 5 == 0) ? "ERR_" + (idx % 20) : null)
                  .build();
          return Row.withSchema(schema)
              .addValue(eventId)
              .addValue(userId)
              .addValue(count)
              .addValue(score)
              .addValue(active)
              .addValue(amount)
              .addValue(eventTime)
              .addValue(eventDate)
              .addValue(eventLocalTime)
              .addValue(eventLocalDateTime)
              .addValue(optionalNote)
              .addValue(optionalParentId)
              .addValue(tags)
              .addValue(metrics)
              .addValue(context)
              .build();
        }
      case WIDE:
        {
          Row.Builder builder = Row.withSchema(schema);
          for (int i = 0; i < WIDE_FIELD_COUNT; i++) {
            boolean nullable = (i % 4 == 3);
            if (nullable && ((idx + i) % 3 == 0)) {
              builder.addValue(null);
              continue;
            }
            switch (i % 6) {
              case 0:
                builder.addValue(10_000L * i + idx);
                break;
              case 1:
                builder.addValue("val-" + i + "-" + (idx % 256));
                break;
              case 2:
                builder.addValue(((idx + i) % 10000) / 100.0);
                break;
              case 3:
                builder.addValue(idx * 7 + i);
                break;
              case 4:
                builder.addValue(((idx + i) & 1) == 0);
                break;
              default:
                builder.addValue(Instant.ofEpochMilli(BASE_EPOCH_MILLIS + (idx * 97L) + i));
                break;
            }
          }
          return builder.build();
        }
      default:
        throw new IllegalArgumentException("Unsupported schema profile: " + profile);
    }
  }

  private static String buildPayload(int idx, int targetLength) {
    if (targetLength <= 0) {
      return "";
    }
    StringBuilder sb = new StringBuilder(targetLength);
    sb.append("payload-").append(idx).append('-');
    int seed = idx * 31 + 17;
    while (sb.length() < targetLength) {
      char c = (char) ('a' + ((seed + sb.length()) & 15));
      sb.append(c);
    }
    if (sb.length() > targetLength) {
      sb.setLength(targetLength);
    }
    return sb.toString();
  }

  static final class RowPool {
    final Row[] rows;
    final String[] jsonStrings;
    final int[] jsonByteSizes;
    final int[] encodedRowByteSizes;

    RowPool(Row[] rows, String[] jsonStrings, int[] jsonByteSizes, int[] encodedRowByteSizes) {
      this.rows = rows;
      this.jsonStrings = jsonStrings;
      this.jsonByteSizes = jsonByteSizes;
      this.encodedRowByteSizes = encodedRowByteSizes;
    }
  }

  private static final class PoolKey {
    final SchemaProfile profile;
    final int payloadSizeBytes;

    PoolKey(SchemaProfile profile, int payloadSizeBytes) {
      this.profile = profile;
      this.payloadSizeBytes = payloadSizeBytes;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof PoolKey)) {
        return false;
      }
      PoolKey poolKey = (PoolKey) o;
      return payloadSizeBytes == poolKey.payloadSizeBytes && profile == poolKey.profile;
    }

    @Override
    public int hashCode() {
      return Objects.hash(profile, payloadSizeBytes);
    }
  }
}
