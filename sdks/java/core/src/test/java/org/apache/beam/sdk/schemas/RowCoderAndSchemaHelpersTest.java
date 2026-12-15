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
package org.apache.beam.sdk.schemas;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.apache.beam.sdk.coders.BigEndianShortCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.RowCoderGenerator;
import org.apache.beam.sdk.coders.RowWireCodec;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.logicaltypes.Date;
import org.apache.beam.sdk.schemas.logicaltypes.MicrosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.NanosDuration;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.OneOfType;
import org.apache.beam.sdk.schemas.logicaltypes.Time;
import org.apache.beam.sdk.schemas.logicaltypes.UuidLogicalType;
import org.apache.beam.sdk.util.BufferedElementCountingOutputStream;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.util.VarInt;
import org.apache.beam.sdk.util.common.ElementByteSizeObserver;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithGettersCachePlan;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests covering {@link RowCoderGenerator} (wide/chunked/loop-fallback/evolution), {@link
 * RowWireCodec}, {@link RowWithGettersCachePlan}, {@link OneOfType}, {@link
 * SetterBasedCreatorFactory}, and chunked {@link org.apache.beam.sdk.schemas.utils.POJOUtils}
 * creators.
 */
@RunWith(JUnit4.class)
public class RowCoderAndSchemaHelpersTest {

  public enum Status {
    NEW,
    ACTIVE,
    CLOSED,
    ARCHIVED
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class NestedItem {
    public String label;
    public int qty;
    public double price;

    public NestedItem() {}

    public NestedItem(String label, int qty, double price) {
      this.label = label;
      this.qty = qty;
      this.price = price;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof NestedItem)) {
        return false;
      }
      NestedItem that = (NestedItem) o;
      return qty == that.qty
          && Double.compare(price, that.price) == 0
          && Objects.equals(label, that.label);
    }

    @Override
    public int hashCode() {
      return Objects.hash(label, qty, price);
    }
  }

  @DefaultSchema(JavaBeanSchema.class)
  public static class FluentCountingBean {
    private int id;
    private @Nullable String name = "default-name";
    private @Nullable Long count;
    private List<String> tags = new ArrayList<>();
    private Map<String, Long> metrics = new HashMap<>();
    final transient AtomicInteger nameGetterCalls = new AtomicInteger();

    public int getId() {
      return id;
    }

    public FluentCountingBean setId(int id) {
      this.id = id;
      return this;
    }

    public @Nullable String getName() {
      nameGetterCalls.incrementAndGet();
      return name;
    }

    public FluentCountingBean setName(@Nullable String name) {
      this.name = name;
      return this;
    }

    public @Nullable Long getCount() {
      return count;
    }

    public void setCount(@Nullable Long count) {
      this.count = count;
    }

    public List<String> getTags() {
      return tags;
    }

    public void setTags(List<String> tags) {
      this.tags = tags;
    }

    public Map<String, Long> getMetrics() {
      return metrics;
    }

    public void setMetrics(Map<String, Long> metrics) {
      this.metrics = metrics;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof FluentCountingBean)) {
        return false;
      }
      FluentCountingBean that = (FluentCountingBean) o;
      return id == that.id
          && Objects.equals(name, that.name)
          && Objects.equals(count, that.count)
          && Objects.equals(tags, that.tags)
          && Objects.equals(metrics, that.metrics);
    }

    @Override
    public int hashCode() {
      return Objects.hash(id, name, count);
    }
  }

  private static byte[] encode(Coder coder, Object value) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    coder.encode(value, out);
    return out.toByteArray();
  }

  private static long observeSize(Coder coder, Object value) throws Exception {
    final long[] total = {0L};
    ElementByteSizeObserver obs =
        new ElementByteSizeObserver() {
          @Override
          protected void reportElementSize(long elementSize) {
            total[0] += elementSize;
          }
        };
    coder.registerByteSizeObserver(value, obs);
    obs.advance();
    return total[0];
  }

  @Test
  public void testWideRowCoderOver64FieldsAndBigDecimalBoundaries() throws Exception {
    Schema.Builder sb = Schema.builder();
    Object[] vals = new Object[70];
    for (int i = 0; i < 70; i++) {
      sb.addNullableInt32Field("f_" + i);
      vals[i] = (i % 7 == 0) ? null : (i * -13);
    }
    Schema wide = sb.build();
    RowCoder wideCoder = RowCoder.of(wide);
    Row row = Row.withSchema(wide).addValues(vals).build();
    byte[] bytes = encode(wideCoder, row);
    assertEquals(row, wideCoder.decode(new ByteArrayInputStream(bytes)));
    assertEquals(bytes.length, observeSize(wideCoder, row));

    // Also test BigDecimal boundaries bit-for-bit against BigDecimalCoder.
    BigDecimal[] decimals = {
      BigDecimal.ZERO,
      new BigDecimal("0.00"),
      BigDecimal.ONE,
      new BigDecimal("-1"),
      new BigDecimal("127"),
      new BigDecimal("128"),
      new BigDecimal("-128"),
      new BigDecimal("-129"),
      new BigDecimal("32767"),
      new BigDecimal("32768"),
      new BigDecimal("-32768"),
      new BigDecimal("-32769"),
      BigDecimal.valueOf(Long.MAX_VALUE, 10),
      BigDecimal.valueOf(Long.MIN_VALUE, -5),
      new BigDecimal(BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE), 2),
      new BigDecimal(BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE), 2),
    };
    org.apache.beam.sdk.coders.BigDecimalCoder refCoder =
        org.apache.beam.sdk.coders.BigDecimalCoder.of();
    byte[] scratch = new byte[256];
    for (BigDecimal bd : decimals) {
      ByteArrayOutputStream actual = new ByteArrayOutputStream();
      int pos = RowWireCodec.packDecimal(bd, scratch, 0, actual);
      RowWireCodec.flush(scratch, pos, actual);
      byte[] expected = encode(refCoder, bd);
      assertArrayEquals("BigDecimal wire mismatch for " + bd, expected, actual.toByteArray());
      assertEquals(bd, RowWireCodec.readDecimal(new ByteArrayInputStream(expected), scratch));
      assertEquals(expected.length, RowWireCodec.sizeOfDecimal(bd));
    }
  }

  @Test
  public void testChunkedUnknownSizeIterableDecoding() throws Exception {
    byte[] scratch = new byte[256];
    // Emit a ListCoder stream using unknown-size (-1) chunked framing.
    ByteArrayOutputStream strStream = new ByteArrayOutputStream();
    strStream.write(new byte[] {(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff});
    BufferedElementCountingOutputStream counting =
        new BufferedElementCountingOutputStream(strStream);
    for (String s : Arrays.asList("one", "two", "three")) {
      counting.markElementStart();
      StringUtf8Coder.of().encode(s, counting);
    }
    counting.finish();
    assertEquals(
        Arrays.asList("one", "two", "three"),
        RowWireCodec.readStringList(new ByteArrayInputStream(strStream.toByteArray()), scratch));

    // Ensure IterableCoder reference gives the exact same bytes.
    Iterable<Integer> nonCollection = () -> Arrays.asList(10, -20, 30).iterator();
    ByteArrayOutputStream intStream = new ByteArrayOutputStream();
    IterableCoder.of(VarIntCoder.of()).encode(nonCollection, intStream);
    assertEquals(
        Arrays.asList(10, -20, 30),
        RowWireCodec.readInt32List(new ByteArrayInputStream(intStream.toByteArray()), scratch));
  }

  private static List<Object> nonRandomAccessList(Object... values) {
    return new AbstractList<Object>() {
      @Override
      public Object get(int index) {
        return values[index];
      }

      @Override
      public int size() {
        return values.length;
      }
    };
  }

  @Test
  public void testRowFieldCodecActiveAndStorageVariantsWireIdentical() throws Exception {
    Schema nonNullSchema =
        Schema.builder()
            .addInt32Field("a")
            .addInt64Field("b")
            .addDoubleField("c")
            .addStringField("d")
            .build();
    RowCoder nonNullCoder = RowCoder.of(nonNullSchema);
    assertTrue(
        "Expected generated RowFieldCodec for nonNullSchema",
        RowCoderGenerator.hasGeneratedFieldCodec(RowCoderGenerator.generate(nonNullSchema)));

    Object[] vals = new Object[] {42, 9_876_543_210L, 3.14, "hello"};
    Row builderRow = Row.withSchema(nonNullSchema).addValues(vals).build();
    Row arrayRow = Row.attachValues(nonNullSchema, vals);
    Row nonRaRow = Row.attachValues(nonNullSchema, nonRandomAccessList(vals));
    byte[] builderBytes = encode(nonNullCoder, builderRow);
    assertArrayEquals(builderBytes, encode(nonNullCoder, arrayRow));
    assertArrayEquals(builderBytes, encode(nonNullCoder, nonRaRow));
    assertEquals(builderRow, nonNullCoder.decode(new ByteArrayInputStream(builderBytes)));

    Schema nullableSchema =
        Schema.builder()
            .addInt32Field("a")
            .addNullableStringField("b")
            .addNullableInt64Field("c")
            .addDoubleField("d")
            .build();
    RowCoder nullableCoder = RowCoder.of(nullableSchema);
    assertTrue(
        "Expected generated RowFieldCodec for nullableSchema",
        RowCoderGenerator.hasGeneratedFieldCodec(RowCoderGenerator.generate(nullableSchema)));

    Object[] nullableVals = new Object[] {7, null, 123L, 2.5};
    Row nullableBuilderRow = Row.withSchema(nullableSchema).addValues(nullableVals).build();
    Row nullableArrayRow = Row.attachValues(nullableSchema, nullableVals);
    Row nullableNonRaRow = Row.attachValues(nullableSchema, nonRandomAccessList(nullableVals));
    byte[] nullableBytes = encode(nullableCoder, nullableBuilderRow);
    assertArrayEquals(nullableBytes, encode(nullableCoder, nullableArrayRow));
    assertArrayEquals(nullableBytes, encode(nullableCoder, nullableNonRaRow));
    assertEquals(nullableBuilderRow, nullableCoder.decode(new ByteArrayInputStream(nullableBytes)));
    assertEquals(nullableBytes.length, observeSize(nullableCoder, nullableBuilderRow));
    assertEquals(nullableBytes.length, observeSize(nullableCoder, nullableArrayRow));

    // 65..1024 fields uses a chunked generated RowFieldCodec (single-method cutoff stays at 64).
    Schema.Builder wideBuilder = Schema.builder();
    Object[] wideVals = new Object[70];
    for (int i = 0; i < 70; i++) {
      wideBuilder.addNullableStringField("f" + i);
      wideVals[i] = (i % 7 == 0) ? null : ("v" + i);
    }
    Schema wideSchema = wideBuilder.build();
    RowCoder wideCoder = RowCoder.of(wideSchema);
    assertTrue(RowCoderGenerator.hasGeneratedFieldCodec(RowCoderGenerator.generate(wideSchema)));
    Row wideBuilderRow = Row.withSchema(wideSchema).addValues(wideVals).build();
    Row wideArrayRow = Row.attachValues(wideSchema, wideVals);
    byte[] wideBytes = encode(wideCoder, wideBuilderRow);
    assertArrayEquals(wideBytes, encode(wideCoder, wideArrayRow));
    assertEquals(wideBuilderRow, wideCoder.decode(new ByteArrayInputStream(wideBytes)));
  }

  @Test
  public void testGeneratedRowCoderAndSetterCreatorSerialization() throws Exception {
    Schema schema =
        Schema.builder().addInt32Field("a").addNullableStringField("b").addInt64Field("c").build();
    Coder<Row> generated = RowCoderGenerator.generate(schema);
    assertTrue(RowCoderGenerator.hasGeneratedFieldCodec(generated));
    Coder<Row> cloned = SerializableUtils.clone(generated);
    assertTrue(RowCoderGenerator.hasGeneratedFieldCodec(cloned));
    Row row = Row.withSchema(schema).addValues(12, "hi", 34L).build();
    byte[] bytes = encode(cloned, row);
    assertArrayEquals(encode(generated, row), bytes);
    assertEquals(row, cloned.decode(new ByteArrayInputStream(bytes)));

    Schema beanSchema = SchemaRegistry.createDefault().getSchema(FluentCountingBean.class);
    SetterBasedCreatorFactory creatorFactory =
        new SetterBasedCreatorFactory(
            (td, s) ->
                org.apache.beam.sdk.schemas.utils.JavaBeanUtils.getSetters(
                    td,
                    s,
                    new JavaBeanSchema.SetterTypeSupplier(),
                    new org.apache.beam.sdk.schemas.utils.ByteBuddyUtils
                        .DefaultTypeConversionsFactory()));
    SchemaUserTypeCreator creator =
        creatorFactory.create(TypeDescriptor.of(FluentCountingBean.class), beanSchema);
    SchemaUserTypeCreator clonedCreator = SerializableUtils.clone(creator);
    Object[] params = new Object[beanSchema.getFieldCount()];
    params[beanSchema.indexOf("id")] = 5;
    params[beanSchema.indexOf("name")] = "cloned";
    params[beanSchema.indexOf("count")] = 99L;
    params[beanSchema.indexOf("tags")] = Collections.singletonList("t");
    params[beanSchema.indexOf("metrics")] = Collections.singletonMap("k", 1L);
    Object created = clonedCreator.create(params);
    FluentCountingBean bean = (FluentCountingBean) created;
    assertEquals(5, bean.getId());
    assertEquals("cloned", bean.getName());
  }

  @Test
  public void testRowCoderNestedSchemaWithNullUuid() throws Exception {
    Schema inner = Schema.builder().addStringField("s").addInt32Field("n").build();
    inner.setUUID(null);
    Schema outer =
        Schema.builder()
            .addRowField("sub", inner)
            .addArrayField("list", FieldType.row(inner))
            .build();
    RowCoder coder = RowCoder.of(outer);
    Row subRow = Row.withSchema(inner).addValues("ok", 1).build();
    Row outerRow =
        Row.withSchema(outer).addValues(subRow, Collections.singletonList(subRow)).build();
    byte[] bytes = encode(coder, outerRow);
    assertEquals(outerRow, coder.decode(new ByteArrayInputStream(bytes)));
  }

  @Test
  public void testOneOfTypeCoercionAndValidation() {
    OneOfType oneOf =
        OneOfType.create(
            Schema.Field.of("bytes", FieldType.BYTES),
            Schema.Field.of("dt", FieldType.DATETIME),
            Schema.Field.of("num", FieldType.INT64));
    Row bytesRow =
        oneOf.toBaseType(oneOf.createValue("bytes", ByteBuffer.wrap(new byte[] {1, 2, 3})));
    assertArrayEquals(new byte[] {1, 2, 3}, bytesRow.getBytes("bytes"));

    DateTime nonUtc = new DateTime(1_700_000_000_000L, DateTimeZone.forOffsetHours(-5));
    Row dtRow = oneOf.toBaseType(oneOf.createValue("dt", nonUtc));
    assertEquals(nonUtc.toInstant(), dtRow.getDateTime("dt").toInstant());

    assertThrows(
        RuntimeException.class, () -> oneOf.toBaseType(oneOf.createValue("num", "not-a-long")));
  }

  @Test
  public void testReadNullMaskBoundsValidation() {
    byte[] buf = new byte[16];
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readNullMask(new ByteArrayInputStream(new byte[16]), -1, buf));
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readNullMask(new ByteArrayInputStream(new byte[16]), 9, buf));
  }

  private static Schema buildWideSchema(int fieldCount, boolean nullable, boolean staticEncoding) {
    Schema.Builder b = Schema.builder();
    for (int i = 0; i < fieldCount; i++) {
      FieldType ft;
      switch (i % 8) {
        case 0:
          ft = FieldType.INT32;
          break;
        case 1:
          ft = FieldType.INT64;
          break;
        case 2:
          ft = FieldType.DOUBLE;
          break;
        case 3:
          ft = FieldType.BOOLEAN;
          break;
        case 4:
          ft = FieldType.STRING;
          break;
        case 5:
          ft = FieldType.DATETIME;
          break;
        case 6:
          ft = FieldType.BYTES;
          break;
        default:
          ft = FieldType.FLOAT;
          break;
      }
      if (nullable) {
        ft = ft.withNullable(true);
      }
      b.addField("f_" + i, ft);
    }
    if (staticEncoding) {
      b.setOptions(
          Schema.Options.builder()
              .setOption("beam:option:row:static_encoding", FieldType.BOOLEAN, true)
              .build());
    }
    return b.build();
  }

  private static Row buildWideRow(Schema schema, boolean sparseNulls, boolean arrayBacked) {
    int n = schema.getFieldCount();
    Object[] arr = new Object[n];
    for (int i = 0; i < n; i++) {
      if (sparseNulls && (i % 3 == 0 || i == n - 1)) {
        arr[i] = null;
        continue;
      }
      switch (i % 8) {
        case 0:
          arr[i] = 1000 + i;
          break;
        case 1:
          arr[i] = 1_000_000_000L + i;
          break;
        case 2:
          arr[i] = 3.25 + i;
          break;
        case 3:
          arr[i] = (i & 1) == 0;
          break;
        case 4:
          arr[i] = "val-" + i;
          break;
        case 5:
          arr[i] = Instant.ofEpochMilli(1_700_000_000_000L + i);
          break;
        case 6:
          arr[i] = ("b-" + i).getBytes(StandardCharsets.UTF_8);
          break;
        default:
          arr[i] = 1.5f + i;
          break;
      }
    }
    return arrayBacked
        ? Row.attachValues(schema, arr)
        : Row.withSchema(schema).attachValues(new ArrayList<>(Arrays.asList(arr)));
  }

  @Test
  public void testChunkedRowCoder300FieldsRoundTripAndEvolution() throws Exception {
    for (boolean nullable : new boolean[] {false, true}) {
      Schema schema = buildWideSchema(300, nullable, false);
      Coder<Row> coder = RowCoderGenerator.generate(schema);
      assertTrue(
          "Expected chunked generated field codec for 300-field schema",
          RowCoderGenerator.hasGeneratedFieldCodec(coder));

      // Verify Java serialization preserves chunked codec.
      Coder<Row> cloned = SerializableUtils.clone(coder);
      assertTrue(RowCoderGenerator.hasGeneratedFieldCodec(cloned));

      for (boolean arrayBacked : new boolean[] {true, false}) {
        Row nonNullRow = buildWideRow(schema, false, arrayBacked);
        byte[] bytes = encode(cloned, nonNullRow);
        assertEquals(nonNullRow, cloned.decode(new ByteArrayInputStream(bytes)));
        assertEquals(bytes.length, observeSize(cloned, nonNullRow));

        if (nullable) {
          Row sparseRow = buildWideRow(schema, true, arrayBacked);
          byte[] sparseBytes = encode(cloned, sparseRow);
          assertEquals(sparseRow, cloned.decode(new ByteArrayInputStream(sparseBytes)));
          assertEquals(sparseBytes.length, observeSize(cloned, sparseRow));

          // All-null row exercises full 38-byte bitmap.
          Row allNullRow = Row.attachValues(schema, new Object[300]);
          byte[] allNullBytes = encode(cloned, allNullRow);
          assertEquals(allNullRow, cloned.decode(new ByteArrayInputStream(allNullBytes)));
          assertEquals(allNullBytes.length, observeSize(cloned, allNullRow));
        }
      }
    }

    // Static encoding 300-field row.
    Schema staticSchema = buildWideSchema(300, false, true);
    Coder<Row> staticCoder = RowCoderGenerator.generate(staticSchema);
    assertTrue(RowCoderGenerator.hasGeneratedFieldCodec(staticCoder));
    Row staticRow = buildWideRow(staticSchema, false, true);
    byte[] staticBytes = encode(staticCoder, staticRow);
    assertEquals(staticRow, staticCoder.decode(new ByteArrayInputStream(staticBytes)));
    assertEquals(staticBytes.length, observeSize(staticCoder, staticRow));

    // Schema evolution: stream written with 200 fields decoded by 300-field schema (nullable).
    Schema s200 = buildWideSchema(200, true, false);
    Schema s300 = buildWideSchema(300, true, false);
    Row row200 = buildWideRow(s200, true, true);
    byte[] bytes200 = encode(RowCoder.of(s200), row200);
    Row decoded300 = RowCoder.of(s300).decode(new ByteArrayInputStream(bytes200));
    for (int i = 0; i < 200; i++) {
      if (s200.getField(i).getType().getTypeName() == Schema.TypeName.BYTES) {
        assertArrayEquals(row200.getBytes(i), decoded300.getBytes(i));
      } else {
        Object expectedVal = row200.getValue(i);
        Object actualVal = decoded300.getValue(i);
        assertEquals(expectedVal, actualVal);
      }
    }
    for (int i = 200; i < 300; i++) {
      assertNull(decoded300.getValue(i));
    }
  }

  @Test
  public void testVeryWideRowCoder1100FieldsLoopFallback() throws Exception {
    Schema schema = buildWideSchema(1100, true, false);
    Coder<Row> coder = RowCoderGenerator.generate(schema);
    assertFalse(
        "Schemas above 1024 fields should use the buffered loop fallback",
        RowCoderGenerator.hasGeneratedFieldCodec(coder));
    Row row = buildWideRow(schema, true, true);
    byte[] bytes = encode(coder, row);
    assertEquals(row, coder.decode(new ByteArrayInputStream(bytes)));
    assertEquals(bytes.length, observeSize(coder, row));
  }

  @Test
  public void testRowWithGettersCompactContainerCacheOnWideSchema() {
    Schema.Builder b = Schema.builder();
    for (int i = 0; i < 300; i++) {
      if (i == 5) {
        b.addNullableArrayField("list_5", FieldType.STRING);
      } else if (i == 250) {
        b.addNullableMapField("map_250", FieldType.STRING, FieldType.INT64);
      } else {
        b.addInt32Field("f_" + i);
      }
    }
    Schema schema = b.build();
    RowWithGettersCachePlan plan = schema.getRowWithGettersCachePlan();
    assertEquals(2, plan.getCacheSlotCount());
    assertEquals(0, plan.getCacheSlot(5));
    assertEquals(1, plan.getCacheSlot(250));
    assertEquals(-1, plan.getCacheSlot(0));
    assertEquals(-1, plan.getCacheSlot(100));
    assertEquals(-1, plan.getCacheSlot(299));

    AtomicInteger listCalls = new AtomicInteger();
    AtomicInteger mapCalls = new AtomicInteger();
    List<FieldValueGetter<Object, Object>> getters = new ArrayList<>(300);
    for (int i = 0; i < 300; i++) {
      final int idx = i;
      getters.add(
          new FieldValueGetter<Object, Object>() {
            @Override
            public Object get(Object object) {
              if (idx == 5) {
                listCalls.incrementAndGet();
                return Arrays.asList("a", "b");
              }
              if (idx == 250) {
                mapCalls.incrementAndGet();
                return null; // exercises NULL_SENTINEL caching in compact slot 1
              }
              return idx;
            }

            @Override
            public String name() {
              return schema.getField(idx).getName();
            }
          });
    }

    Row row =
        Row.withFieldValueGetters(schema, getters, new Object(), TypeDescriptor.of(Object.class));
    assertEquals(Integer.valueOf(42), row.getInt32(42));
    assertEquals(Arrays.asList("a", "b"), new ArrayList<>(Objects.requireNonNull(row.getArray(5))));
    assertEquals(Arrays.asList("a", "b"), new ArrayList<>(Objects.requireNonNull(row.getArray(5))));
    assertNull(row.getMap(250));
    assertNull(row.getMap(250));
    assertEquals("Container getter at index 5 should be cached", 1, listCalls.get());
    assertEquals("Null container getter at index 250 should be cached", 1, mapCalls.get());
  }

  @Test
  public void testRowWireCodecVarIntAndVarLongEdgeCases() throws Exception {
    int[] intVals = {
      0,
      1,
      127,
      128,
      1000,
      16383,
      16384,
      (1 << 21) - 1,
      1 << 21,
      (1 << 28) - 1,
      1 << 28,
      Integer.MAX_VALUE,
      -1,
      -128,
      Integer.MIN_VALUE
    };
    for (int v : intVals) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      VarInt.encode(v, out);
      assertEquals(v, RowWireCodec.readVarInt(new ByteArrayInputStream(out.toByteArray())));
    }
    // Non-canonical 6-byte encoding of 0 must still decode to 0.
    assertEquals(
        0,
        RowWireCodec.readVarInt(
            new ByteArrayInputStream(
                new byte[] {(byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0})));
    // 5-byte 32-bit overflow (1L << 32), 6-byte overflow (1L << 40), and negative long (-1L).
    for (long over : new long[] {1L << 32, 1L << 40, -1L}) {
      ByteArrayOutputStream overOut = new ByteArrayOutputStream();
      VarInt.encode(over, overOut);
      assertThrows(
          IOException.class,
          () -> RowWireCodec.readVarInt(new ByteArrayInputStream(overOut.toByteArray())));
    }
    // EOF on byte 0 vs unterminated at byte 2, 3, 4, 5, and 6.
    assertThrows(
        CoderException.class, () -> RowWireCodec.readVarInt(new ByteArrayInputStream(new byte[0])));
    for (int len = 1; len <= 5; len++) {
      byte[] trunc = new byte[len];
      Arrays.fill(trunc, (byte) 0x80);
      assertThrows(
          IOException.class, () -> RowWireCodec.readVarInt(new ByteArrayInputStream(trunc)));
    }

    long[] longVals = {
      0L,
      1L,
      127L,
      128L,
      16383L,
      16384L,
      (1L << 21) - 1,
      1L << 21,
      (1L << 28) - 1,
      1L << 28,
      1_000_000_000L,
      (1L << 35) - 1,
      1L << 35,
      1_700_000_000_000L,
      (1L << 49) - 1,
      (1L << 63) - 1,
      Long.MAX_VALUE,
      -1L,
      Long.MIN_VALUE
    };
    for (long v : longVals) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      VarInt.encode(v, out);
      assertEquals(v, RowWireCodec.readVarLong(new ByteArrayInputStream(out.toByteArray())));
    }
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readVarLong(new ByteArrayInputStream(new byte[0])));
    for (int len = 1; len <= 9; len++) {
      byte[] trunc = new byte[len];
      Arrays.fill(trunc, (byte) 0x81);
      assertThrows(
          IOException.class, () -> RowWireCodec.readVarLong(new ByteArrayInputStream(trunc)));
    }
    // 10th byte > 1 and 11-byte stream both overflow 64-bit unsigned varlong.
    byte[] bad10 = new byte[] {-1, -1, -1, -1, -1, -1, -1, -1, -1, 2};
    assertThrows(
        IOException.class, () -> RowWireCodec.readVarLong(new ByteArrayInputStream(bad10)));
    byte[] bad11 = new byte[] {-128, -128, -128, -128, -128, -128, -128, -128, -128, -128, 0};
    assertThrows(
        IOException.class, () -> RowWireCodec.readVarLong(new ByteArrayInputStream(bad11)));
  }

  /**
   * InputStream that delivers at most 1 byte per read(byte[], int, int) call to exercise
   * readExactSlow.
   */
  private static final class OneByteAtATimeInputStream extends InputStream {
    private final byte[] data;
    private int pos;

    OneByteAtATimeInputStream(byte[] data) {
      this.data = data;
    }

    @Override
    public int read() {
      return pos < data.length ? (data[pos++] & 0xFF) : -1;
    }

    @Override
    public int read(byte[] b, int off, int len) {
      if (pos >= data.length) {
        return -1;
      }
      if (len <= 0) {
        return 0;
      }
      b[off] = data[pos++];
      return 1;
    }
  }

  @Test
  public void testRowWireCodecZeroLenReadNullBytesShortVarHandleAndPools() throws Exception {
    byte[] scratch = new byte[512];
    // Zero-length reads at EOF on ByteArrayInputStream must succeed (C1 regression guard).
    assertEquals(0L, RowWireCodec.readNullMask(new ByteArrayInputStream(new byte[0]), 0, scratch));
    assertSame(
        scratch, RowWireCodec.readNullBytes(new ByteArrayInputStream(new byte[0]), 0, scratch));
    // Negative nullByteLen must throw CoderException in readNullBytes and packWideNullHeader.
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readNullBytes(new ByteArrayInputStream(new byte[4]), -1, scratch));
    assertThrows(
        CoderException.class,
        () ->
            RowWireCodec.packWideNullHeader(
                100, new byte[4], -1, scratch, new ByteArrayOutputStream()));

    // packWideNullHeader boundary tests: 0, 502 (fits 512), 503 & 513 (direct stream), small buf.
    for (int nullLen : new int[] {0, 502, 503, 513}) {
      byte[] bitmap = new byte[nullLen];
      for (int i = 0; i < nullLen; i++) {
        bitmap[i] = (byte) ((i * 31 + 7) & 0xFF);
      }
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      int pos = RowWireCodec.packWideNullHeader(5000, bitmap, nullLen, scratch, out);
      RowWireCodec.flush(scratch, pos, out);
      ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());
      assertEquals(5000, RowWireCodec.readVarInt(in));
      int decodedLen = RowWireCodec.readVarInt(in);
      assertEquals(nullLen, decodedLen);
      byte[] read = RowWireCodec.readNullBytes(in, decodedLen, scratch);
      if (nullLen <= scratch.length) {
        assertSame(scratch, read);
      }
      for (int i = 0; i < nullLen; i++) {
        assertEquals(bitmap[i], read[i]);
      }
    }
    // Custom undersized buffer (< 10 bytes) must not throw ArrayIndexOutOfBoundsException (C3).
    ByteArrayOutputStream smallBufOut = new ByteArrayOutputStream();
    byte[] smallBuf = new byte[4];
    byte[] b8 = new byte[] {1, 2, 3, 4, 5, 6, 7, 8};
    int sp = RowWireCodec.packWideNullHeader(200, b8, 8, smallBuf, smallBufOut);
    RowWireCodec.flush(smallBuf, sp, smallBufOut);
    ByteArrayInputStream sbi = new ByteArrayInputStream(smallBufOut.toByteArray());
    assertEquals(200, RowWireCodec.readVarInt(sbi));
    assertEquals(8, RowWireCodec.readVarInt(sbi));
    byte[] readSmall = RowWireCodec.readNullBytes(sbi, 8, smallBuf);
    assertArrayEquals(b8, readSmall);

    // extractChunkNullMask32 partial chunks (1, 2, 3 bytes), full 4-byte chunk with bit 31 set,
    // OOB.
    assertEquals(0, RowWireCodec.extractChunkNullMask32(new byte[0], 0, 0));
    byte[] maskBytes = new byte[] {0x12, 0x34, 0x56, (byte) 0x80, 0x01, 0x02, 0x03};
    assertEquals(0x80563412, RowWireCodec.extractChunkNullMask32(maskBytes, 7, 0));
    assertEquals(0x00030201, RowWireCodec.extractChunkNullMask32(maskBytes, 7, 1));
    assertEquals(0x00000201, RowWireCodec.extractChunkNullMask32(maskBytes, 6, 1));
    assertEquals(0x00000001, RowWireCodec.extractChunkNullMask32(maskBytes, 5, 1));
    assertEquals(0, RowWireCodec.extractChunkNullMask32(maskBytes, 7, 2));

    // SHORT_BE VarHandle packInt16 / readInt16 boundaries vs BigEndianShortCoder.
    BigEndianShortCoder shortCoder = BigEndianShortCoder.of();
    for (short s :
        new short[] {Short.MIN_VALUE, -1000, -128, -1, 0, 1, 127, 1000, Short.MAX_VALUE}) {
      ByteArrayOutputStream actual = new ByteArrayOutputStream();
      int p = RowWireCodec.packInt16(s, scratch, 0, actual);
      RowWireCodec.flush(scratch, p, actual);
      byte[] expected = encode(shortCoder, s);
      assertArrayEquals(expected, actual.toByteArray());
      assertEquals(s, RowWireCodec.readInt16(new ByteArrayInputStream(expected), scratch));
      assertEquals(s, RowWireCodec.readInt16(new OneByteAtATimeInputStream(expected), scratch));
    }

    // Exercise readExactSlow partial reads on readDouble, readFloat, readString, readNullBytes.
    ByteArrayOutputStream slowStream = new ByteArrayOutputStream();
    int p = RowWireCodec.packDouble(3.141592653589793, scratch, 0, slowStream);
    p = RowWireCodec.packFloat(-2.5f, scratch, p, slowStream);
    p = RowWireCodec.packString("partial-read-utf8-café", scratch, p, slowStream);
    RowWireCodec.flush(scratch, p, slowStream);
    OneByteAtATimeInputStream slowIn = new OneByteAtATimeInputStream(slowStream.toByteArray());
    assertEquals(3.141592653589793, RowWireCodec.readDouble(slowIn, scratch), 0.0);
    assertEquals(-2.5f, RowWireCodec.readFloat(slowIn, scratch), 0.0f);
    assertEquals("partial-read-utf8-café", RowWireCodec.readString(slowIn, scratch));

    // Error branches on readByte, readBoolean, readString, readBytes.
    assertThrows(
        CoderException.class, () -> RowWireCodec.readByte(new ByteArrayInputStream(new byte[0])));
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readBoolean(new ByteArrayInputStream(new byte[0])));
    assertThrows(
        IOException.class,
        () -> RowWireCodec.readBoolean(new ByteArrayInputStream(new byte[] {2})));
    ByteArrayOutputStream negLen = new ByteArrayOutputStream();
    VarInt.encode(-1, negLen);
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readString(new ByteArrayInputStream(negLen.toByteArray()), scratch));
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readBytes(new ByteArrayInputStream(negLen.toByteArray())));
    assertArrayEquals(
        new byte[0], RowWireCodec.readBytes(new ByteArrayInputStream(new byte[] {0})));
    // >512-byte string hits readStringSlow.
    StringBuilder longSb = new StringBuilder(700);
    for (int i = 0; i < 700; i++) {
      longSb.append((char) ('a' + (i % 26)));
    }
    String longStr = longSb.toString();
    ByteArrayOutputStream longStrOut = new ByteArrayOutputStream();
    p = RowWireCodec.packString(longStr, scratch, 0, longStrOut);
    RowWireCodec.flush(scratch, p, longStrOut);
    assertEquals(
        longStr,
        RowWireCodec.readString(new ByteArrayInputStream(longStrOut.toByteArray()), scratch));

    // RefScratchPool re-entrancy & reference clearing for GC safety.
    RowWireCodec.RefScratchPool refPool = RowWireCodec.refScratchPool();
    Object[] r1 = refPool.acquire(10);
    Object[] r2 = refPool.acquire(10);
    assertTrue("Re-entrant acquire must return distinct arrays", r1 != r2);
    r1[0] = "secret";
    r1[9] = "tail";
    refPool.release(r1, 10);
    refPool.release(r2, 10);
    assertNull("Released RefScratchPool slots must be nulled for GC", r1[0]);
    assertNull("Released RefScratchPool slots must be nulled for GC", r1[9]);
  }

  @Test
  public void testWideRowCoderCutoffsOverridesRowBodyRichTypesEvolutionAndHuge4200()
      throws Exception {
    // Exact cutoff boundaries: 64 (unrolled), 65 (chunked), 1024 (chunked max), 1025 (loop).
    for (int width : new int[] {64, 65, 1024, 1025}) {
      Schema s = buildWideSchema(width, true, false);
      Coder<Row> c = RowCoderGenerator.generate(s);
      assertEquals(
          "hasGeneratedFieldCodec mismatch at width=" + width,
          width <= 1024,
          RowCoderGenerator.hasGeneratedFieldCodec(c));
      Row r = buildWideRow(s, true, true);
      byte[] bytes = encode(c, r);
      assertEquals(r, c.decode(new ByteArrayInputStream(bytes)));
      assertEquals(bytes.length, observeSize(c, r));
    }

    // Exercise encRowC* (non-RowWithStorage RowWithGetters on wide non-nullable + static schemas).
    for (boolean staticEnc : new boolean[] {false, true}) {
      Schema s70 = buildWideSchema(70, false, staticEnc);
      RowCoder c70 = RowCoder.of(s70);
      Row storageRow = buildWideRow(s70, false, true);
      List<FieldValueGetter<Row, Object>> getters = new ArrayList<>(70);
      for (int i = 0; i < 70; i++) {
        final int idx = i;
        getters.add(
            new FieldValueGetter<Row, Object>() {
              @Override
              public Object get(Row object) {
                return object.getValue(idx);
              }

              @Override
              public String name() {
                return s70.getField(idx).getName();
              }
            });
      }
      Row gettersRow =
          Row.withFieldValueGetters(s70, getters, storageRow, TypeDescriptor.of(Row.class));
      byte[] storageBytes = encode(c70, storageRow);
      byte[] gettersBytes = encode(c70, gettersRow);
      assertArrayEquals(storageBytes, gettersBytes);
      assertEquals(storageRow, c70.decode(new ByteArrayInputStream(gettersBytes)));
      assertEquals(gettersBytes.length, observeSize(c70, gettersRow));

      // Non-RandomAccess list on wide non-nullable / static schema.
      Object[] rawNn = new Object[70];
      for (int i = 0; i < 70; i++) {
        rawNn[i] = storageRow.getValue(i);
      }
      Row nonRaNn = Row.attachValues(s70, nonRandomAccessList(rawNn));
      assertArrayEquals(storageBytes, encode(c70, nonRaNn));
    }

    // Non-RandomAccess list and staticEncoding + nullable on wide schema.
    Schema s70Null = buildWideSchema(70, true, false);
    RowCoder c70Null = RowCoder.of(s70Null);
    Row arr70Null = buildWideRow(s70Null, true, true);
    Object[] raw70 = new Object[70];
    for (int i = 0; i < 70; i++) {
      raw70[i] = arr70Null.getValue(i);
    }
    Row nonRa70Null = Row.attachValues(s70Null, nonRandomAccessList(raw70));
    byte[] arr70Bytes = encode(c70Null, arr70Null);
    assertArrayEquals(arr70Bytes, encode(c70Null, nonRa70Null));
    assertEquals(arr70Null, c70Null.decode(new ByteArrayInputStream(arr70Bytes)));

    Schema s70StaticNull = buildWideSchema(70, true, true);
    RowCoder c70StaticNull = RowCoder.of(s70StaticNull);
    Row r70StaticNull = buildWideRow(s70StaticNull, false, true);
    byte[] staticNullBytes = encode(c70StaticNull, r70StaticNull);
    assertEquals(r70StaticNull, c70StaticNull.decode(new ByteArrayInputStream(staticNullBytes)));

    // Wide all-int schema exercises !needsDecodeScratch (0 ScratchPool checkouts).
    Schema.Builder intOnlyB = Schema.builder();
    Object[] intOnlyVals = new Object[70];
    for (int i = 0; i < 70; i++) {
      intOnlyB.addNullableInt32Field("i_" + i);
      intOnlyVals[i] = (i == 1 || i == 69) ? null : (i * 100);
    }
    Schema intOnlyS = intOnlyB.build();
    RowCoder intOnlyC = RowCoder.of(intOnlyS);
    Row intOnlyRow = Row.attachValues(intOnlyS, intOnlyVals);
    byte[] intOnlyBytes = encode(intOnlyC, intOnlyRow);
    assertEquals(intOnlyRow, intOnlyC.decode(new ByteArrayInputStream(intOnlyBytes)));
    assertEquals(intOnlyBytes.length, observeSize(intOnlyC, intOnlyRow));

    // Rich 70-field wide RowCoder touching coders, elemCoders, mid-chunk emitFlush, and all kinds.
    Schema nestedS = Schema.builder().addStringField("k").addInt32Field("v").build();
    Schema.Builder richB = Schema.builder();
    List<Object> richVals = new ArrayList<>(70);
    richB.addByteField("f_byte");
    richVals.add((byte) -7);
    richB.addInt16Field("f_short");
    richVals.add((short) -1234);
    richB.addDecimalField("f_dec");
    richVals.add(new BigDecimal("12345.67"));
    richB.addLogicalTypeField("f_date", new Date());
    richVals.add(LocalDate.of(2026, 5, 19));
    richB.addLogicalTypeField("f_time", new Time());
    richVals.add(LocalTime.of(12, 34, 56, 789));
    richB.addLogicalTypeField("f_ldt", new org.apache.beam.sdk.schemas.logicaltypes.DateTime());
    richVals.add(LocalDateTime.of(2026, 5, 19, 12, 34, 56));
    richB.addLogicalTypeField("f_uuid", new UuidLogicalType());
    richVals.add(new UUID(123L, 456L));
    richB.addLogicalTypeField("f_micros", new MicrosInstant());
    richVals.add(java.time.Instant.ofEpochSecond(1_700_000_000L, 123_000L));
    richB.addLogicalTypeField("f_nanos", new NanosInstant());
    richVals.add(java.time.Instant.ofEpochSecond(1_700_000_000L, 123_456_789L));
    richB.addLogicalTypeField("f_dur", new NanosDuration());
    richVals.add(Duration.ofSeconds(42, 999));
    richB.addArrayField("f_slist", FieldType.STRING);
    richVals.add(Arrays.asList("a", "b"));
    richB.addArrayField("f_ilist", FieldType.INT32);
    richVals.add(Arrays.asList(1, 2, 3));
    richB.addArrayField("f_llist", FieldType.INT64);
    richVals.add(Arrays.asList(10L, 20L));
    richB.addArrayField("f_dlist", FieldType.DOUBLE);
    richVals.add(Arrays.asList(1.5, 2.5));
    richB.addArrayField("f_rlist", FieldType.row(nestedS));
    richVals.add(
        Arrays.asList(
            Row.withSchema(nestedS).addValues("n1", 1).build(),
            Row.withSchema(nestedS).addValues("n2", 2).build()));
    richB.addMapField("f_slmap", FieldType.STRING, FieldType.INT64);
    richVals.add(ImmutableMap.of("x", 10L));
    richB.addMapField("f_ssmap", FieldType.STRING, FieldType.STRING);
    richVals.add(ImmutableMap.of("y", "z"));
    richB.addRowField("f_row", nestedS);
    richVals.add(Row.withSchema(nestedS).addValues("inner", 99).build());
    richB.addArrayField("f_other", FieldType.STRING.withNullable(true));
    richVals.add(Arrays.asList("ok", null, "tail"));
    for (int i = richVals.size(); i < 70; i++) {
      richB.addNullableStringField("pad_" + i);
      richVals.add((i % 11 == 0) ? null : ("p-" + i));
    }
    Schema richS = richB.build();
    RowCoder richC = RowCoder.of(richS);
    assertTrue(RowCoderGenerator.hasGeneratedFieldCodec(RowCoderGenerator.generate(richS)));
    Row richR = Row.withSchema(richS).attachValues(richVals);
    byte[] richBytes = encode(richC, richR);
    assertEquals(richR, richC.decode(new ByteArrayInputStream(richBytes)));
    assertEquals(richBytes.length, observeSize(richC, richR));

    // Non-identity encoding positions on wide 70-field chunked coder and 1050-field loop fallback.
    for (int width : new int[] {70, 1050}) {
      Schema s = buildWideSchema(width, true, false);
      Map<String, Integer> reversed = new HashMap<>();
      for (int i = 0; i < width; i++) {
        reversed.put("f_" + i, width - 1 - i);
      }
      RowCoderGenerator.overrideEncodingPositions(Objects.requireNonNull(s.getUUID()), reversed);
      RowCoder c = RowCoder.of(s);
      Row arrRow = buildWideRow(s, true, true);
      Row listRow = buildWideRow(s, true, false);
      byte[] bArr = encode(c, arrRow);
      byte[] bList = encode(c, listRow);
      assertArrayEquals(bArr, bList);
      assertEquals(arrRow, c.decode(new ByteArrayInputStream(bArr)));
      assertEquals(bArr.length, observeSize(c, arrRow));
    }

    // Shrinking evolution (300 -> 200 with nullByteLen == 0 and > 0) and early-null nullByteLen<=8.
    Schema s200 = buildWideSchema(200, true, false);
    Schema s300 = buildWideSchema(300, true, false);
    Row row300NoNull = buildWideRow(s300, false, true);
    byte[] b300NoNull = encode(RowCoder.of(s300), row300NoNull);
    Row dec200NoNull = RowCoder.of(s200).decode(new ByteArrayInputStream(b300NoNull));
    assertEquals(200, dec200NoNull.getFieldCount());
    assertEquals(row300NoNull.getInt32(0), dec200NoNull.getInt32(0));
    Row row300Sparse = buildWideRow(s300, true, true);
    byte[] b300Sparse = encode(RowCoder.of(s300), row300Sparse);
    Row dec200Sparse = RowCoder.of(s200).decode(new ByteArrayInputStream(b300Sparse));
    assertNull(dec200Sparse.getValue(0));
    assertEquals(row300Sparse.getInt64(1), dec200Sparse.getInt64(1));
    // Early-only null (field 1 null -> nullByteLen == 1 <= 8 on a 300-field chunked coder).
    Object[] earlyNullVals = new Object[300];
    for (int i = 0; i < 300; i++) {
      earlyNullVals[i] = row300NoNull.getValue(i);
    }
    earlyNullVals[1] = null;
    Row earlyNullRow = Row.attachValues(s300, earlyNullVals);
    byte[] earlyNullBytes = encode(RowCoder.of(s300), earlyNullRow);
    assertEquals(earlyNullRow, RowCoder.of(s300).decode(new ByteArrayInputStream(earlyNullBytes)));
    // Growing evolution with nullByteLen == 0 (200 -> 300).
    Row row200NoNull = buildWideRow(s200, false, true);
    byte[] b200NoNull = encode(RowCoder.of(s200), row200NoNull);
    Row dec300From200 = RowCoder.of(s300).decode(new ByteArrayInputStream(b200NoNull));
    assertEquals(row200NoNull.getInt32(0), dec300From200.getInt32(0));
    assertNull(dec300From200.getValue(250));

    // >4096 fields (4200 fields -> 525-byte null bitmap > SCRATCH_SIZE) with reversed positions.
    Schema.Builder hugeB = Schema.builder();
    Object[] hugeArr = new Object[4200];
    Map<String, Integer> hugePos = new HashMap<>(4200 * 2);
    for (int i = 0; i < 4200; i++) {
      hugeB.addNullableInt32Field("h_" + i);
      hugeArr[i] = (i == 0 || i == 2000 || i == 4199) ? null : i;
      hugePos.put("h_" + i, 4199 - i);
    }
    Schema hugeS = hugeB.build();
    RowCoderGenerator.overrideEncodingPositions(Objects.requireNonNull(hugeS.getUUID()), hugePos);
    RowCoder hugeC = RowCoder.of(hugeS);
    Row hugeArrRow = Row.attachValues(hugeS, hugeArr);
    Row hugeListRow = Row.withSchema(hugeS).attachValues(new ArrayList<>(Arrays.asList(hugeArr)));
    byte[] hugeBytesArr = encode(hugeC, hugeArrRow);
    byte[] hugeBytesList = encode(hugeC, hugeListRow);
    assertArrayEquals(hugeBytesArr, hugeBytesList);
    assertEquals(hugeArrRow, hugeC.decode(new ByteArrayInputStream(hugeBytesArr)));
    assertEquals(hugeBytesArr.length, observeSize(hugeC, hugeArrRow));
  }

  /** >128-field POJO without a zero-arg constructor (regression test for T1/C2). */
  @DefaultSchema(JavaFieldSchema.class)
  public static class Wide130NoNoArgPojo {
    public int f000, f001, f002, f003, f004, f005, f006, f007, f008, f009;
    public int f010, f011, f012, f013, f014, f015, f016, f017, f018, f019;
    public int f020, f021, f022, f023, f024, f025, f026, f027, f028, f029;
    public int f030, f031, f032, f033, f034, f035, f036, f037, f038, f039;
    public int f040, f041, f042, f043, f044, f045, f046, f047, f048, f049;
    public int f050, f051, f052, f053, f054, f055, f056, f057, f058, f059;
    public int f060, f061, f062, f063, f064, f065, f066, f067, f068, f069;
    public int f070, f071, f072, f073, f074, f075, f076, f077, f078, f079;
    public int f080, f081, f082, f083, f084, f085, f086, f087, f088, f089;
    public int f090, f091, f092, f093, f094, f095, f096, f097, f098, f099;
    public int f100, f101, f102, f103, f104, f105, f106, f107, f108, f109;
    public int f110, f111, f112, f113, f114, f115, f116, f117, f118, f119;
    public int f120, f121, f122, f123, f124, f125, f126, f127, f128, f129;

    public Wide130NoNoArgPojo(int x) {
      this.f000 = x;
    }
  }

  public static class Wide130RichBase {
    public byte baseByte;
    public short baseShort;
    public float baseFloat;
    public boolean baseBool;
    public @Nullable Integer baseBoxInt;
  }

  /**
   * >128-field POJO subclass with inherited fields, all primitives, and non-trivial setter types.
   */
  @DefaultSchema(JavaFieldSchema.class)
  public static class Wide130RichSubPojo extends Wide130RichBase {
    public byte[] fBytes;
    public LocalDate fDate;
    public Status fStatus;
    public List<String> fList;
    public Map<String, Long> fMap;
    public NestedItem fNested;
    public @Nullable String fNullStr;
    public int p000, p001, p002, p003, p004, p005, p006, p007, p008, p009;
    public int p010, p011, p012, p013, p014, p015, p016, p017, p018, p019;
    public int p020, p021, p022, p023, p024, p025, p026, p027, p028, p029;
    public int p030, p031, p032, p033, p034, p035, p036, p037, p038, p039;
    public int p040, p041, p042, p043, p044, p045, p046, p047, p048, p049;
    public int p050, p051, p052, p053, p054, p055, p056, p057, p058, p059;
    public int p060, p061, p062, p063, p064, p065, p066, p067, p068, p069;
    public int p070, p071, p072, p073, p074, p075, p076, p077, p078, p079;
    public int p080, p081, p082, p083, p084, p085, p086, p087, p088, p089;
    public int p090, p091, p092, p093, p094, p095, p096, p097, p098, p099;
    public int p100, p101, p102, p103, p104, p105, p106, p107, p108, p109;
    public int p110, p111, p112, p113, p114, p115, p116, p117;

    public Wide130RichSubPojo() {}
  }

  @Test
  public void testChunkedPojoCreatorMissingNoArgAndRichSubclass130Fields() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    Schema noNoArgSchema = registry.getSchema(Wide130NoNoArgPojo.class);
    Object[] zeros = new Object[130];
    Arrays.fill(zeros, 0);
    Row noNoArgRow = Row.attachValues(noNoArgSchema, zeros);
    RuntimeException ex =
        assertThrows(
            RuntimeException.class,
            () -> registry.getFromRowFunction(Wide130NoNoArgPojo.class).apply(noNoArgRow));
    assertTrue(
        "Expected descriptive zero-arg constructor message, got: " + ex.getMessage(),
        ex.getMessage() != null && ex.getMessage().contains("zero-argument constructor"));

    SchemaCoder<Wide130RichSubPojo> coder = registry.getSchemaCoder(Wide130RichSubPojo.class);
    assertEquals(130, coder.getSchema().getFieldCount());
    Wide130RichSubPojo orig = new Wide130RichSubPojo();
    orig.baseByte = -9;
    orig.baseShort = 321;
    orig.baseFloat = 4.25f;
    orig.baseBool = true;
    orig.baseBoxInt = null;
    orig.fBytes = new byte[] {9, 8, 7};
    orig.fDate = LocalDate.of(2026, 7, 4);
    orig.fStatus = Status.ACTIVE;
    orig.fList = Arrays.asList("one", "two");
    orig.fMap = ImmutableMap.of("m", 42L);
    orig.fNested = new NestedItem("sub", 5, 6.5);
    orig.fNullStr = null;
    orig.p000 = 10;
    orig.p117 = 1170;

    Row row = coder.getToRowFunction().apply(orig);
    Wide130RichSubPojo recreated = coder.getFromRowFunction().apply(row);
    assertEquals(orig.baseByte, recreated.baseByte);
    assertEquals(orig.baseShort, recreated.baseShort);
    assertEquals(orig.baseFloat, recreated.baseFloat, 0.0f);
    assertEquals(orig.baseBool, recreated.baseBool);
    assertNull(recreated.baseBoxInt);
    assertArrayEquals(orig.fBytes, recreated.fBytes);
    assertEquals(orig.fDate, recreated.fDate);
    assertEquals(orig.fStatus, recreated.fStatus);
    assertEquals(orig.fList, recreated.fList);
    assertEquals(orig.fMap, recreated.fMap);
    assertEquals(orig.fNested, recreated.fNested);
    assertNull(recreated.fNullStr);
    assertEquals(10, recreated.p000);
    assertEquals(1170, recreated.p117);
  }

  @Test
  public void testSchemaCompactContainerCacheZeroBit63IterableAndSerialization() {
    // 0 container fields: count == 0, valid index -> -1, OOB throws IndexOutOfBoundsException.
    Schema noContainers = Schema.builder().addInt32Field("a").addStringField("b").build();
    RowWithGettersCachePlan noPlan = noContainers.getRowWithGettersCachePlan();
    assertEquals(0, noPlan.getCacheSlotCount());
    assertEquals(-1, noPlan.getCacheSlot(0));
    assertEquals(-1, noPlan.getCacheSlot(1));
    assertThrows(IndexOutOfBoundsException.class, () -> noPlan.getCacheSlot(-1));
    assertThrows(IndexOutOfBoundsException.class, () -> noPlan.getCacheSlot(2));

    // Wide 300-field schema with containers at index 0, 5, 63 (bit 63 POPCNT!), 64, and 250.
    Schema.Builder b = Schema.builder();
    for (int i = 0; i < 300; i++) {
      if (i == 0) {
        b.addArrayField("c_0", FieldType.STRING);
      } else if (i == 5) {
        b.addIterableField("c_5", FieldType.INT32);
      } else if (i == 63) {
        b.addMapField("c_63", FieldType.STRING, FieldType.INT64);
      } else if (i == 64) {
        b.addArrayField("c_64", FieldType.STRING);
      } else if (i == 250) {
        b.addIterableField("c_250", FieldType.STRING);
      } else {
        b.addInt32Field("f_" + i);
      }
    }
    Schema original = b.build();
    for (Schema s : new Schema[] {original, SerializableUtils.clone(original)}) {
      RowWithGettersCachePlan plan = s.getRowWithGettersCachePlan();
      assertEquals(5, plan.getCacheSlotCount());
      assertEquals(0, plan.getCacheSlot(0));
      assertEquals(1, plan.getCacheSlot(5));
      assertEquals(2, plan.getCacheSlot(63));
      assertEquals(3, plan.getCacheSlot(64));
      assertEquals(4, plan.getCacheSlot(250));
      assertEquals(-1, plan.getCacheSlot(1));
      assertEquals(-1, plan.getCacheSlot(62));
      assertEquals(-1, plan.getCacheSlot(65));
      assertEquals(-1, plan.getCacheSlot(299));
      assertThrows(IndexOutOfBoundsException.class, () -> plan.getCacheSlot(-1));
      assertThrows(IndexOutOfBoundsException.class, () -> plan.getCacheSlot(300));
    }

    // Verify RowWithGetters caches ITERABLE at index 250.
    AtomicInteger iterCalls = new AtomicInteger();
    List<FieldValueGetter<Object, Object>> getters = new ArrayList<>(300);
    for (int i = 0; i < 300; i++) {
      final int idx = i;
      getters.add(
          new FieldValueGetter<Object, Object>() {
            @Override
            public Object get(Object object) {
              if (idx == 250) {
                iterCalls.incrementAndGet();
                return Arrays.asList("it1", "it2");
              }
              return idx;
            }

            @Override
            public String name() {
              return original.getField(idx).getName();
            }
          });
    }
    Row row =
        Row.withFieldValueGetters(original, getters, new Object(), TypeDescriptor.of(Object.class));
    List<String> first = new ArrayList<>();
    Objects.requireNonNull(row.getIterable(250)).forEach(e -> first.add((String) e));
    List<String> second = new ArrayList<>();
    Objects.requireNonNull(row.getIterable(250)).forEach(e -> second.add((String) e));
    assertEquals(Arrays.asList("it1", "it2"), first);
    assertEquals(Arrays.asList("it1", "it2"), second);
    assertEquals(1, iterCalls.get());
  }
}
