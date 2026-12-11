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
package org.apache.beam.sdk.coders;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import net.bytebuddy.jar.asm.MethodVisitor;
import net.bytebuddy.jar.asm.Opcodes;
import org.apache.beam.sdk.schemas.FieldValueGetter;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.Date;
import org.apache.beam.sdk.schemas.logicaltypes.DateTime;
import org.apache.beam.sdk.schemas.logicaltypes.MicrosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.NanosDuration;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.Time;
import org.apache.beam.sdk.schemas.logicaltypes.UuidLogicalType;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.util.VarInt;
import org.apache.beam.sdk.util.common.ElementByteSizeObserver;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests all 29 {@link RowCoderGeneratorUtils.FieldKind}s across unrolled (&le;64), chunked
 * (65..1024), and interpreted (&gt;1024) {@link RowCoderGenerator} tiers, plus byte-size
 * observation, {@code RowWithGetters}, non-identity encoding positions, and schema evolution.
 */
@RunWith(JUnit4.class)
public class RowCoderGeneratorTieredTest {

  private static final Schema INNER_SCHEMA =
      Schema.builder().addInt32Field("id").addStringField("label").build();

  private static final FieldType[] ALL_29_TYPES = {
    FieldType.BYTE,
    FieldType.INT16,
    FieldType.INT32,
    FieldType.INT64,
    FieldType.FLOAT,
    FieldType.DOUBLE,
    FieldType.BOOLEAN,
    FieldType.DATETIME,
    FieldType.STRING,
    FieldType.BYTES,
    FieldType.row(INNER_SCHEMA),
    FieldType.DECIMAL,
    FieldType.logicalType(DateTime.of(3)), // OTHER (precision < 9 falls back to LogicalTypeCoder)
    FieldType.logicalType(new Date()),
    FieldType.logicalType(new Time()),
    FieldType.logicalType(new DateTime()), // LOCAL_DATETIME (direct)
    FieldType.logicalType(new UuidLogicalType()),
    FieldType.logicalType(new MicrosInstant()),
    FieldType.logicalType(new NanosInstant()),
    FieldType.logicalType(new NanosDuration()),
    FieldType.array(FieldType.STRING),
    FieldType.array(FieldType.INT32),
    FieldType.array(FieldType.INT64),
    FieldType.array(FieldType.DOUBLE),
    FieldType.array(FieldType.row(INNER_SCHEMA)),
    FieldType.map(FieldType.STRING, FieldType.INT64),
    FieldType.map(FieldType.STRING, FieldType.STRING),
    FieldType.map(FieldType.STRING, FieldType.INT32),
    FieldType.map(FieldType.STRING, FieldType.DOUBLE),
  };

  private static final class RecordingObserver extends ElementByteSizeObserver {
    long total;

    @Override
    protected void reportElementSize(long elementByteSize) {
      total += elementByteSize;
    }
  }

  private static Object sampleValue(int kindIdx, int fieldIdx) {
    Row inner = Row.withSchema(INNER_SCHEMA).addValues(fieldIdx, "lbl-" + fieldIdx).build();
    switch (kindIdx) {
      case 0:
        return (byte) (fieldIdx & 0x7F);
      case 1:
        return (short) (fieldIdx * 3);
      case 2:
        return fieldIdx * 100;
      case 3:
        return fieldIdx * 10_000L;
      case 4:
        return fieldIdx + 0.25f;
      case 5:
        return fieldIdx + 0.5d;
      case 6:
        return (fieldIdx & 1) == 0;
      case 7:
        return Instant.ofEpochMilli(1_000_000L + fieldIdx);
      case 8:
        return "str-" + fieldIdx;
      case 9:
        return ("b-" + fieldIdx).getBytes(StandardCharsets.UTF_8);
      case 10:
        return inner;
      case 11:
        return BigDecimal.valueOf(fieldIdx * 100L + 7, 2);
      case 12:
        return LocalDateTime.of(2026, 4, 10, 8, 15, fieldIdx % 60, 123_000_000);
      case 13:
        return LocalDate.ofEpochDay(20_000L + fieldIdx);
      case 14:
        return LocalTime.ofSecondOfDay(fieldIdx % 86_400);
      case 15:
        return LocalDateTime.of(2026, 4, 10, 8, 15, fieldIdx % 60, 123_456_789);
      case 16:
        return new UUID(100L + fieldIdx, 200L + fieldIdx);
      case 17:
        return java.time.Instant.ofEpochSecond(1_700_000_000L + fieldIdx, 456_000);
      case 18:
        return java.time.Instant.ofEpochSecond(1_700_000_000L + fieldIdx, 456_789);
      case 19:
        return Duration.ofSeconds(fieldIdx, 789);
      case 20:
        return Arrays.asList("s" + fieldIdx, "t" + fieldIdx);
      case 21:
        return Arrays.asList(fieldIdx, fieldIdx + 1);
      case 22:
        return Arrays.asList((long) fieldIdx, fieldIdx + 10L);
      case 23:
        return Arrays.asList(fieldIdx + 0.1, fieldIdx + 0.2);
      case 24:
        return Collections.singletonList(inner);
      case 25:
        return Collections.singletonMap("k" + fieldIdx, (long) fieldIdx);
      case 26:
        return Collections.singletonMap("k" + fieldIdx, "v" + fieldIdx);
      case 27:
        return Collections.singletonMap("k" + fieldIdx, fieldIdx);
      case 28:
        return Collections.singletonMap("k" + fieldIdx, fieldIdx + 0.5);
      default:
        throw new AssertionError("Unexpected kind: " + kindIdx);
    }
  }

  private static final Schema.Options STATIC_ENCODING_OPTIONS =
      Schema.Options.builder()
          .setOption("beam:option:row:static_encoding", FieldType.BOOLEAN, true)
          .build();

  private static Schema buildSchema(int fieldCount, boolean nullable, boolean reversePositions) {
    return buildSchema(fieldCount, nullable, reversePositions, false);
  }

  private static Schema buildSchema(
      int fieldCount, boolean nullable, boolean reversePositions, boolean staticEncoding) {
    Schema.Builder builder = Schema.builder();
    for (int i = 0; i < fieldCount; i++) {
      FieldType ft = ALL_29_TYPES[i % ALL_29_TYPES.length];
      if (nullable) {
        ft = ft.withNullable(true);
      }
      builder.addField(Field.of("f" + i, ft));
    }
    if (staticEncoding) {
      builder.setOptions(STATIC_ENCODING_OPTIONS);
    }
    Schema schema = builder.build();
    if (reversePositions) {
      Map<String, Integer> positions = new HashMap<>(fieldCount * 2);
      for (int i = 0; i < fieldCount; i++) {
        positions.put("f" + i, fieldCount - 1 - i);
      }
      schema.setEncodingPositions(positions);
    }
    return schema;
  }

  private static @Nullable Object[] buildValues(int fieldCount, int nullMode) {
    // nullMode: 0 = no nulls, 1 = scattered + tail nulls, 2 = all nulls
    @Nullable Object[] values = new Object[fieldCount];
    for (int i = 0; i < fieldCount; i++) {
      if (nullMode == 2) {
        values[i] = null;
      } else if (nullMode == 1 && (i % 7 == 0 || i == fieldCount - 1 || i == fieldCount - 2)) {
        values[i] = null;
      } else {
        values[i] = sampleValue(i % ALL_29_TYPES.length, i);
      }
    }
    return values;
  }

  private static Row asRowWithGetters(Schema schema, @Nullable Object[] values) {
    List<FieldValueGetter<@Nullable Object[], Object>> getters =
        new ArrayList<>(schema.getFieldCount());
    for (int i = 0; i < schema.getFieldCount(); i++) {
      final int idx = i;
      final String name = schema.getField(i).getName();
      getters.add(
          new FieldValueGetter<@Nullable Object[], Object>() {
            @Override
            public @Nullable Object get(@Nullable Object[] arr) {
              return arr[idx];
            }

            @Override
            public String name() {
              return name;
            }
          });
    }
    return Row.withFieldValueGetters(schema, getters, values, TypeDescriptor.of(Object[].class));
  }

  private static void assertRowMatches(
      Schema schema, @Nullable Object[] expected, Row actual, int checkCount) {
    for (int i = 0; i < checkCount; i++) {
      Object exp = expected[i];
      Object act = actual.getValue(i);
      if (exp == null) {
        assertNull("field " + i, act);
      } else if (exp instanceof byte[]) {
        assertArrayEquals("field " + i, (byte[]) exp, (byte[]) act);
      } else {
        assertEquals("field " + i + " (" + schema.getField(i).getType() + ")", exp, act);
      }
    }
  }

  private static void verifyTier(int fieldCount) throws Exception {
    for (boolean nullable : new boolean[] {false, true}) {
      for (boolean reversed : new boolean[] {false, true}) {
        Schema schema = buildSchema(fieldCount, nullable, reversed);
        Coder<Row> coder = RowCoderGenerator.generate(schema);
        int[] modes = nullable ? new int[] {0, 1, 2} : new int[] {0};
        for (int mode : modes) {
          @Nullable Object[] vals = buildValues(fieldCount, mode);
          Row storageRow = Row.attachValues(schema, vals);
          byte[] encodedStorage = CoderUtils.encodeToByteArray(coder, storageRow);
          Row decodedStorage = CoderUtils.decodeFromByteArray(coder, encodedStorage);
          assertRowMatches(schema, vals, decodedStorage, fieldCount);

          RecordingObserver obs = new RecordingObserver();
          coder.registerByteSizeObserver(storageRow, obs);
          obs.advance();
          assertEquals(
              "byte size mismatch for count="
                  + fieldCount
                  + " nullable="
                  + nullable
                  + " reversed="
                  + reversed
                  + " mode="
                  + mode,
              encodedStorage.length,
              obs.total);

          // RowWithGetters produces byte-for-byte identical encoding & byte size.
          Row getterRow = asRowWithGetters(schema, vals);
          byte[] encodedGetters = CoderUtils.encodeToByteArray(coder, getterRow);
          assertArrayEquals(encodedStorage, encodedGetters);
          RecordingObserver gObs = new RecordingObserver();
          coder.registerByteSizeObserver(getterRow, gObs);
          gObs.advance();
          assertEquals(encodedStorage.length, gObs.total);
        }
      }
    }
  }

  @Test
  public void testUnrolledTierAllFieldKinds() throws Exception {
    verifyTier(ALL_29_TYPES.length);
  }

  @Test
  public void testChunkedTierAllFieldKindsAndNoScratchFastPath() throws Exception {
    verifyTier(135); // 65..1024 -> 3 chunks (64 + 64 + 7)

    // 70-field all-INT64 schema triggers chunked decodeNoNullsWide with !needsDecodeScratch.
    Schema.Builder int64Builder = Schema.builder();
    Object[] vals = new Object[70];
    for (int i = 0; i < 70; i++) {
      int64Builder.addInt64Field("n" + i);
      vals[i] = i * 17L;
    }
    Schema noScratchSchema = int64Builder.build();
    Coder<Row> coder = RowCoderGenerator.generate(noScratchSchema);
    Row row = Row.attachValues(noScratchSchema, vals);
    assertTrue(coder.isRegisterByteSizeObserverCheap(row));
    byte[] bytes = CoderUtils.encodeToByteArray(coder, row);
    assertRowMatches(noScratchSchema, vals, CoderUtils.decodeFromByteArray(coder, bytes), 70);
    RecordingObserver obs = new RecordingObserver();
    coder.registerByteSizeObserver(row, obs);
    obs.advance();
    assertEquals(bytes.length, obs.total);
  }

  @Test
  public void testInterpretedTierAllFieldKindsAndHugeNullBitmap() throws Exception {
    verifyTier(1060); // > 1024 -> interpreted tier + huge (> 128 byte) null bitmap
  }

  @Test
  public void testStaticEncodingAcrossAllTiers() throws Exception {
    // 0-field static schema writes 0 bytes (no field count or null bitmap header).
    Schema emptyStatic = Schema.builder().setOptions(STATIC_ENCODING_OPTIONS).build();
    Coder<Row> emptyCoder = RowCoderGenerator.generate(emptyStatic);
    Row emptyRow = Row.withSchema(emptyStatic).build();
    byte[] emptyEncoded = CoderUtils.encodeToByteArray(emptyCoder, emptyRow);
    assertEquals(0, emptyEncoded.length);
    assertEquals(0, CoderUtils.decodeFromByteArray(emptyCoder, emptyEncoded).getFieldCount());
    RecordingObserver emptyObs = new RecordingObserver();
    emptyCoder.registerByteSizeObserver(emptyRow, emptyObs);
    emptyObs.advance();
    assertEquals(0L, emptyObs.total);

    // Fixed-payload static schema hits fixedPayloadSize >= 0 with staticEncoding == true.
    Schema fixedStatic =
        Schema.builder()
            .addByteField("b")
            .addInt16Field("s")
            .addFloatField("f")
            .addDoubleField("d")
            .addBooleanField("z")
            .addDateTimeField("t")
            .setOptions(STATIC_ENCODING_OPTIONS)
            .build();
    Coder<Row> fixedCoder = RowCoderGenerator.generate(fixedStatic);
    Row fixedRow =
        Row.withSchema(fixedStatic)
            .addValues((byte) 1, (short) 2, 3.5f, 4.5d, true, Instant.ofEpochMilli(99L))
            .build();
    byte[] fixedBytes = CoderUtils.encodeToByteArray(fixedCoder, fixedRow);
    assertEquals(24, fixedBytes.length); // 1 + 2 + 4 + 8 + 1 + 8, no header
    assertEquals(fixedRow, CoderUtils.decodeFromByteArray(fixedCoder, fixedBytes));
    RecordingObserver fixedObs = new RecordingObserver();
    fixedCoder.registerByteSizeObserver(fixedRow, fixedObs);
    fixedObs.advance();
    assertEquals(24L, fixedObs.total);

    // 70-field all-INT64 static schema covers chunked static decode with !needsDecodeScratch.
    Schema.Builder int64StaticBuilder = Schema.builder().setOptions(STATIC_ENCODING_OPTIONS);
    Object[] int64Vals = new Object[70];
    for (int i = 0; i < 70; i++) {
      int64StaticBuilder.addInt64Field("n" + i);
      int64Vals[i] = i * 13L;
    }
    Schema int64Static = int64StaticBuilder.build();
    Coder<Row> int64Coder = RowCoderGenerator.generate(int64Static);
    Row int64Row = Row.attachValues(int64Static, int64Vals);
    byte[] int64Bytes = CoderUtils.encodeToByteArray(int64Coder, int64Row);
    assertRowMatches(
        int64Static, int64Vals, CoderUtils.decodeFromByteArray(int64Coder, int64Bytes), 70);

    // All 3 tiers (unrolled 29, chunked 135, interpreted 1060), both non-nullable and
    // nullable-flagged (non-null values), forward and reversed positions, Storage and Getters.
    for (int fieldCount : new int[] {ALL_29_TYPES.length, 135, 1060}) {
      for (boolean nullable : new boolean[] {false, true}) {
        for (boolean reversed : new boolean[] {false, true}) {
          Schema staticSchema = buildSchema(fieldCount, nullable, reversed, true);
          Schema normalSchema = buildSchema(fieldCount, nullable, reversed, false);
          Coder<Row> staticCoder = RowCoderGenerator.generate(staticSchema);
          Coder<Row> normalCoder = RowCoderGenerator.generate(normalSchema);
          @Nullable Object[] vals = buildValues(fieldCount, 0);

          Row storageRow = Row.attachValues(staticSchema, vals);
          byte[] encodedStatic = CoderUtils.encodeToByteArray(staticCoder, storageRow);
          byte[] encodedNormal =
              CoderUtils.encodeToByteArray(normalCoder, Row.attachValues(normalSchema, vals));
          // Static encoding omits VarInt(fieldCount) + 1-byte empty null bitmap.
          assertEquals(
              encodedNormal.length - VarInt.getLength(fieldCount) - 1, encodedStatic.length);
          assertRowMatches(
              staticSchema,
              vals,
              CoderUtils.decodeFromByteArray(staticCoder, encodedStatic),
              fieldCount);

          RecordingObserver obs = new RecordingObserver();
          staticCoder.registerByteSizeObserver(storageRow, obs);
          obs.advance();
          assertEquals(encodedStatic.length, obs.total);

          Row getterRow = asRowWithGetters(staticSchema, vals);
          assertArrayEquals(encodedStatic, CoderUtils.encodeToByteArray(staticCoder, getterRow));
          RecordingObserver gObs = new RecordingObserver();
          staticCoder.registerByteSizeObserver(getterRow, gObs);
          gObs.advance();
          assertEquals(encodedStatic.length, gObs.total);
        }
      }
    }
  }

  @Test
  public void testSchemaEvolutionEmptySchemaStaticHelpersAndPushInt() throws Exception {
    // Empty schema with trailing nullByteLen > 0 skipped cleanly.
    Schema empty = Schema.builder().build();
    Coder<Row> emptyCoder = RowCoderGenerator.generate(empty);
    Row decodedEmpty = CoderUtils.decodeFromByteArray(emptyCoder, new byte[] {0, 2, 0x00, 0x00});
    assertEquals(0, decodedEmpty.getFieldCount());

    // Schema evolution: streamFieldCount < localFieldCount (both nullByteLen == 0 and > 0).
    Schema v1 = Schema.builder().addNullableInt32Field("a").addNullableStringField("b").build();
    Schema v2 =
        Schema.builder()
            .addNullableInt32Field("a")
            .addNullableStringField("b")
            .addNullableInt64Field("c")
            .build();
    Coder<Row> v1Coder = RowCoderGenerator.generate(v1);
    Coder<Row> v2Coder = RowCoderGenerator.generate(v2);

    byte[] v1NoNull =
        CoderUtils.encodeToByteArray(v1Coder, Row.withSchema(v1).addValues(11, "x").build());
    Row evolvedNoNull = CoderUtils.decodeFromByteArray(v2Coder, v1NoNull);
    assertEquals(Integer.valueOf(11), evolvedNoNull.getInt32("a"));
    assertEquals("x", evolvedNoNull.getString("b"));
    assertNull(evolvedNoNull.getInt64("c"));

    byte[] v1WithNull =
        CoderUtils.encodeToByteArray(v1Coder, Row.withSchema(v1).addValues(null, "y").build());
    Row evolvedWithNull = CoderUtils.decodeFromByteArray(v2Coder, v1WithNull);
    assertNull(evolvedWithNull.getInt32("a"));
    assertEquals("y", evolvedWithNull.getString("b"));
    assertNull(evolvedWithNull.getInt64("c"));

    // decodeAfterFieldCount and decodeAfterNullByteLen helpers + error cases.
    ByteArrayInputStream afterFc = new ByteArrayInputStream(v1NoNull);
    int fc = RowWireCodec.readVarInt(afterFc);
    assertEquals(evolvedNoNull, RowCoderGenerator.decodeAfterFieldCount(v2Coder, fc, afterFc));

    ByteArrayInputStream afterNb = new ByteArrayInputStream(v1WithNull);
    int fc2 = RowWireCodec.readVarInt(afterNb);
    int nb2 = RowWireCodec.readVarInt(afterNb);
    assertEquals(
        evolvedWithNull, RowCoderGenerator.decodeAfterNullByteLen(v2Coder, fc2, nb2, afterNb));

    Coder<Row> fakeCoder = RowCoder.of(v2); // not a GeneratedRowCoder
    assertThrows(
        CoderException.class,
        () ->
            RowCoderGenerator.decodeAfterFieldCount(
                fakeCoder, 2, new ByteArrayInputStream(new byte[0])));
    assertThrows(
        CoderException.class,
        () ->
            RowCoderGenerator.decodeAfterNullByteLen(
                fakeCoder, 2, 0, new ByteArrayInputStream(new byte[0])));

    // Negative nullByteLen rejected.
    ByteArrayOutputStream negNull = new ByteArrayOutputStream();
    VarInt.encode(2, negNull);
    VarInt.encode(-1, negNull);
    assertThrows(
        CoderException.class, () -> CoderUtils.decodeFromByteArray(v2Coder, negNull.toByteArray()));

    // isRegisterByteSizeObserverCheap for null, cheap, non-null string (UTF-8 scan is O(len)),
    // and list fields.
    Schema mixed =
        Schema.builder()
            .addInt32Field("i")
            .addNullableStringField("s")
            .addNullableArrayField("arr", FieldType.STRING)
            .build();
    Coder<Row> mixedCoder = RowCoderGenerator.generate(mixed);
    assertFalse(mixedCoder.isRegisterByteSizeObserverCheap(null));
    assertTrue(mixedCoder.isRegisterByteSizeObserverCheap(Row.attachValues(mixed, 1, null, null)));
    assertFalse(
        mixedCoder.isRegisterByteSizeObserverCheap(Row.attachValues(mixed, 1, "abc", null)));
    StringBuilder longStr = new StringBuilder();
    for (int i = 0; i < 1100; i++) {
      longStr.append('a');
    }
    assertFalse(
        mixedCoder.isRegisterByteSizeObserverCheap(
            Row.attachValues(mixed, 1, longStr.toString(), null)));
    assertFalse(
        mixedCoder.isRegisterByteSizeObserverCheap(
            Row.attachValues(mixed, 1, null, Collections.singletonList("x"))));

    // Cover RowCoderGeneratorUtils.pushInt LDC branch (> Short.MAX_VALUE).
    MethodVisitor noop = new MethodVisitor(Opcodes.ASM9) {};
    RowCoderGeneratorUtils.pushInt(noop, -1);
    RowCoderGeneratorUtils.pushInt(noop, 100);
    RowCoderGeneratorUtils.pushInt(noop, 1000);
    RowCoderGeneratorUtils.pushInt(noop, 100_000);
  }

  @Test
  public void testConcurrentGenerateAndOverrideEncodingPositions() throws Exception {
    for (int iter = 0; iter < 12; iter++) {
      // Use a distinct schema shape per iteration so ByteBuddy codegen runs outside cacheLock.
      Schema.Builder sb = Schema.builder().addInt32Field("first").addInt32Field("second");
      for (int k = 0; k < iter; k++) {
        sb.addInt64Field("pad_" + k);
      }
      Schema schema = sb.build();
      UUID uuid = schema.getUUID();
      Map<String, Integer> reversed = new HashMap<>();
      int count = schema.getFieldCount();
      for (int i = 0; i < count; i++) {
        reversed.put(schema.getField(i).getName(), count - 1 - i);
      }

      CountDownLatch start = new CountDownLatch(1);
      AtomicReference<Coder<Row>> generatedRef = new AtomicReference<>();
      AtomicReference<Throwable> errorRef = new AtomicReference<>();

      Thread genThread =
          new Thread(
              () -> {
                try {
                  start.await();
                  generatedRef.set(RowCoderGenerator.generate(schema));
                } catch (Throwable t) {
                  errorRef.compareAndSet(null, t);
                }
              });
      Thread overrideThread =
          new Thread(
              () -> {
                try {
                  start.await();
                  RowCoderGenerator.overrideEncodingPositions(uuid, reversed);
                } catch (Throwable t) {
                  errorRef.compareAndSet(null, t);
                }
              });

      genThread.start();
      overrideThread.start();
      start.countDown();
      genThread.join();
      overrideThread.join();

      if (errorRef.get() != null) {
        throw new AssertionError("Concurrent generate/override failed", errorRef.get());
      }
      Coder<Row> coder = generatedRef.get();
      assertSame(coder, RowCoderGenerator.generate(schema));

      @Nullable Object[] values = new Object[count];
      values[0] = 101;
      values[1] = 202;
      for (int k = 0; k < iter; k++) {
        values[2 + k] = 1000L + k;
      }
      Row row = Row.attachValues(schema, values);
      byte[] bytes = CoderUtils.encodeToByteArray(coder, row);
      assertEquals(row, CoderUtils.decodeFromByteArray(coder, bytes));
    }
  }
}
