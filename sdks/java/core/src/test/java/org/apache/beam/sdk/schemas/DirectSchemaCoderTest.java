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

import static org.apache.beam.sdk.util.ByteBuddyUtils.getClassLoadingStrategy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectStreamClass;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.description.annotation.AnnotationDescription;
import net.bytebuddy.description.modifier.Visibility;
import net.bytebuddy.dynamic.DynamicType;
import net.bytebuddy.dynamic.loading.ByteArrayClassLoader;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.DoubleCoder;
import org.apache.beam.sdk.coders.IterableCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.ListCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.RowCoderGenerator;
import org.apache.beam.sdk.coders.RowWireCodec;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.logicaltypes.MicrosInstant;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.util.VarInt;
import org.apache.beam.sdk.util.common.ElementByteSizeObservableIterable;
import org.apache.beam.sdk.util.common.ElementByteSizeObservableIterator;
import org.apache.beam.sdk.util.common.ElementByteSizeObserver;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.joda.time.DateTimeZone;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests verifying bit-for-bit wire compatibility, byte-size observation, null handling, schema
 * evolution, single-evaluation getters, and thread safety of {@link DirectSchemaCoderGenerator}.
 */
@RunWith(JUnit4.class)
public class DirectSchemaCoderTest {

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

  @DefaultSchema(JavaFieldSchema.class)
  public static class RichPojo {
    public byte fByte;
    public short fShort;
    public int fInt;
    public long fLong;
    public float fFloat;
    public double fDouble;
    public boolean fBool;
    public String fString;
    public byte[] fBytes;
    public BigDecimal fDecimal;
    public Instant fInstant;
    public LocalDate fDate;
    public LocalTime fTime;
    public LocalDateTime fDateTime;
    public java.time.Instant fJavaInstant;
    public UUID fUuid;
    public Status fEnum;
    public List<String> fStrList;
    public List<Integer> fIntList;
    public List<Long> fLongList;
    public List<Double> fDoubleList;
    public List<NestedItem> fNestedList;
    public Map<String, Long> fStrLongMap;
    public Map<String, String> fStrStrMap;
    public Map<String, Integer> fStrIntMap;
    public Map<String, Double> fStrDblMap;
    public NestedItem fNested;

    public RichPojo() {}

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof RichPojo)) {
        return false;
      }
      RichPojo r = (RichPojo) o;
      return fByte == r.fByte
          && fShort == r.fShort
          && fInt == r.fInt
          && fLong == r.fLong
          && Float.floatToIntBits(fFloat) == Float.floatToIntBits(r.fFloat)
          && Double.doubleToLongBits(fDouble) == Double.doubleToLongBits(r.fDouble)
          && fBool == r.fBool
          && Objects.equals(fString, r.fString)
          && Arrays.equals(fBytes, r.fBytes)
          && Objects.equals(fDecimal, r.fDecimal)
          && Objects.equals(fInstant, r.fInstant)
          && Objects.equals(fDate, r.fDate)
          && Objects.equals(fTime, r.fTime)
          && Objects.equals(fDateTime, r.fDateTime)
          && Objects.equals(fJavaInstant, r.fJavaInstant)
          && Objects.equals(fUuid, r.fUuid)
          && fEnum == r.fEnum
          && Objects.equals(fStrList, r.fStrList)
          && Objects.equals(fIntList, r.fIntList)
          && Objects.equals(fLongList, r.fLongList)
          && Objects.equals(fDoubleList, r.fDoubleList)
          && Objects.equals(fNestedList, r.fNestedList)
          && Objects.equals(fStrLongMap, r.fStrLongMap)
          && Objects.equals(fStrStrMap, r.fStrStrMap)
          && Objects.equals(fStrIntMap, r.fStrIntMap)
          && Objects.equals(fStrDblMap, r.fStrDblMap)
          && Objects.equals(fNested, r.fNested);
    }

    @Override
    public int hashCode() {
      return Objects.hash(fInt, fLong, fString, fUuid);
    }
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class NullableWithDefaultsPojo {
    public long requiredId;
    public @Nullable String optStr = "non-null-default";
    public @Nullable Integer optInt = 777;
    public @Nullable Long optLong = 888L;
    public @Nullable Double optDouble = 1.25;
    public @Nullable Boolean optBool = Boolean.TRUE;
    public @Nullable UUID optUuid = new UUID(1L, 2L);
    public @Nullable Status optStatus = Status.ACTIVE;
    public @Nullable NestedItem optNested = new NestedItem("init", 1, 1.0);
    public @Nullable List<String> optList = Collections.singletonList("init");
    public @Nullable Map<String, Long> optMap = Collections.singletonMap("init", 1L);

    public NullableWithDefaultsPojo() {}

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof NullableWithDefaultsPojo)) {
        return false;
      }
      NullableWithDefaultsPojo that = (NullableWithDefaultsPojo) o;
      return requiredId == that.requiredId
          && Objects.equals(optStr, that.optStr)
          && Objects.equals(optInt, that.optInt)
          && Objects.equals(optLong, that.optLong)
          && Objects.equals(optDouble, that.optDouble)
          && Objects.equals(optBool, that.optBool)
          && Objects.equals(optUuid, that.optUuid)
          && optStatus == that.optStatus
          && Objects.equals(optNested, that.optNested)
          && Objects.equals(optList, that.optList)
          && Objects.equals(optMap, that.optMap);
    }

    @Override
    public int hashCode() {
      return Objects.hash(requiredId, optStr, optInt);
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

  @DefaultSchema(JavaFieldSchema.class)
  public static class SmallPojoV2 {
    public @Nullable Integer a;
    public @Nullable String b;
    public @Nullable Long c;

    public SmallPojoV2() {}
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class OrderedPojo {
    public String alpha;
    public int beta;
    public @Nullable String gamma;
    public long delta;

    public OrderedPojo() {}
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

  private static RichPojo sampleRichPojo(String s, BigDecimal dec, int i, long l) {
    RichPojo p = new RichPojo();
    p.fByte = (byte) -42;
    p.fShort = (short) -12345;
    p.fInt = i;
    p.fLong = l;
    p.fFloat = Float.NaN;
    p.fDouble = -0.0;
    p.fBool = true;
    p.fString = s;
    p.fBytes = new byte[] {0, 1, -1, 127, -128};
    p.fDecimal = dec;
    p.fInstant = Instant.ofEpochMilli(1_700_000_000_123L);
    p.fDate = LocalDate.of(2026, 11, 25);
    p.fTime = LocalTime.of(23, 59, 58, 123_456_789);
    p.fDateTime = LocalDateTime.of(1999, 12, 31, 12, 30, 45, 500);
    p.fJavaInstant = java.time.Instant.ofEpochSecond(-12345L, 987_654_321);
    p.fUuid = new UUID(0xFEDCBA9876543210L, 0x0123456789ABCDEFL);
    p.fEnum = Status.ARCHIVED;
    p.fStrList = Arrays.asList("", "ascii", "café", "🚀");
    p.fIntList = Arrays.asList(Integer.MIN_VALUE, -1, 0, 127, 128, Integer.MAX_VALUE);
    p.fLongList = Arrays.asList(Long.MIN_VALUE, -1L, 0L, 127L, 128L, Long.MAX_VALUE);
    p.fDoubleList = Arrays.asList(-0.0, 0.0, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY);
    p.fNestedList = Arrays.asList(new NestedItem("a", 1, 2.5), new NestedItem("bé", -3, 0.0));
    // Use HashMap with the same expected size as RowWithGetters' GetMap converter so map iteration
    // order matches RowCoder byte-for-byte.
    p.fStrLongMap = Maps.newHashMapWithExpectedSize(2);
    p.fStrLongMap.put("k1", -1L);
    p.fStrLongMap.put("clé", Long.MAX_VALUE);
    p.fStrStrMap = Maps.newHashMapWithExpectedSize(2);
    p.fStrStrMap.put("a", "");
    p.fStrStrMap.put("b", "val-🚀");
    p.fStrIntMap = new LinkedHashMap<>();
    p.fStrIntMap.put("x", -100);
    p.fStrDblMap = new LinkedHashMap<>();
    p.fStrDblMap.put("pi", Math.PI);
    p.fNested = new NestedItem("Seattle", 98101, 47.6062);
    return p;
  }

  private static String repeatChar(char c, int count) {
    char[] chars = new char[count];
    Arrays.fill(chars, c);
    return new String(chars);
  }

  @Test
  public void testRichPojoWireIdentityWithRowCoder() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<RichPojo> coder = registry.getSchemaCoder(RichPojo.class);
    assertTrue("Expected DirectSchemaCoder for RichPojo", coder.hasDirectCoder());
    RowCoder rowCoder = RowCoder.of(coder.getSchema());

    RichPojo[] cases =
        new RichPojo[] {
          sampleRichPojo("", BigDecimal.ZERO, 0, 0L),
          sampleRichPojo(repeatChar('a', 127), new BigDecimal("127"), 127, 127L),
          sampleRichPojo(repeatChar('b', 128), new BigDecimal("128"), 128, 128L),
          sampleRichPojo(repeatChar('c', 253), new BigDecimal("-128"), -1, -1L),
          sampleRichPojo(
              repeatChar('d', 254), new BigDecimal("-129"), Integer.MIN_VALUE, Long.MIN_VALUE),
          sampleRichPojo(repeatChar('e', 255), new BigDecimal("32767"), 16383, Long.MAX_VALUE),
          sampleRichPojo(repeatChar('f', 512), new BigDecimal("-32769"), 16384, -999_999_999_999L),
          sampleRichPojo(
              "hello café 日本語 🚀", new BigDecimal(BigInteger.valueOf(Long.MAX_VALUE), 5), -42, 42L),
          sampleRichPojo(
              "abc\uD800xyz", // unpaired high surrogate inside ASCII string
              new BigDecimal("1234567890123456789012345678901234567890.99"),
              Integer.MAX_VALUE,
              1L),
          sampleRichPojo("min-long", new BigDecimal(BigInteger.valueOf(Long.MIN_VALUE), -3), 0, 0L),
        };

    for (RichPojo p : cases) {
      byte[] directBytes = encode(coder, p);
      Row asRow = coder.getToRowFunction().apply(p);
      byte[] rowBytes = encode(rowCoder, asRow);
      assertArrayEquals("Wire mismatch for string=" + p.fString, rowBytes, directBytes);

      RichPojo decoded = coder.decode(new ByteArrayInputStream(directBytes));
      RichPojo expectedPojo = p;
      if (p.fString.indexOf('\uD800') >= 0) {
        // UTF-8 encoding replaces unpaired surrogates with '?' identically to StringUtf8Coder.
        expectedPojo = sampleRichPojo("abc?xyz", p.fDecimal, p.fInt, p.fLong);
        assertEquals("abc?xyz", decoded.fString);
      }
      assertEquals(expectedPojo, decoded);

      // Cross-decode: RowCoder bytes -> DirectSchemaCoder and DirectSchemaCoder bytes -> RowCoder.
      RichPojo fromRowBytes = coder.decode(new ByteArrayInputStream(rowBytes));
      assertEquals(expectedPojo, fromRowBytes);
      Row rowDecoded = rowCoder.decode(new ByteArrayInputStream(directBytes));
      assertEquals(expectedPojo, coder.getFromRowFunction().apply(rowDecoded));

      assertEquals(directBytes.length, observeSize(coder, p));
      assertEquals(rowBytes.length, observeSize(rowCoder, asRow));
    }

    // Empty lists & maps.
    RichPojo empty = sampleRichPojo("", BigDecimal.ONE, 1, 1L);
    empty.fBytes = new byte[0];
    empty.fStrList = Collections.emptyList();
    empty.fIntList = Collections.emptyList();
    empty.fLongList = Collections.emptyList();
    empty.fDoubleList = Collections.emptyList();
    empty.fNestedList = Collections.emptyList();
    empty.fStrLongMap = Collections.emptyMap();
    empty.fStrStrMap = Collections.emptyMap();
    empty.fStrIntMap = Collections.emptyMap();
    empty.fStrDblMap = Collections.emptyMap();
    byte[] directEmpty = encode(coder, empty);
    byte[] rowEmpty = encode(rowCoder, coder.getToRowFunction().apply(empty));
    assertArrayEquals(rowEmpty, directEmpty);
    assertEquals(empty, coder.decode(new ByteArrayInputStream(directEmpty)));
    assertEquals(directEmpty.length, observeSize(coder, empty));
  }

  @Test
  public void testNullablePojoOverwritesConstructorDefaults() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<NullableWithDefaultsPojo> coder =
        registry.getSchemaCoder(NullableWithDefaultsPojo.class);
    assertTrue("Expected DirectSchemaCoder", coder.hasDirectCoder());
    RowCoder rowCoder = RowCoder.of(coder.getSchema());

    NullableWithDefaultsPojo allNulls = new NullableWithDefaultsPojo();
    allNulls.requiredId = 42L;
    allNulls.optStr = null;
    allNulls.optInt = null;
    allNulls.optLong = null;
    allNulls.optDouble = null;
    allNulls.optBool = null;
    allNulls.optUuid = null;
    allNulls.optStatus = null;
    allNulls.optNested = null;
    allNulls.optList = null;
    allNulls.optMap = null;

    byte[] directBytes = encode(coder, allNulls);
    byte[] rowBytes = encode(rowCoder, coder.getToRowFunction().apply(allNulls));
    assertArrayEquals(rowBytes, directBytes);
    assertEquals(directBytes.length, observeSize(coder, allNulls));

    NullableWithDefaultsPojo decoded = coder.decode(new ByteArrayInputStream(directBytes));
    assertEquals(42L, decoded.requiredId);
    assertNull(decoded.optStr);
    assertNull(decoded.optInt);
    assertNull(decoded.optLong);
    assertNull(decoded.optDouble);
    assertNull(decoded.optBool);
    assertNull(decoded.optUuid);
    assertNull(decoded.optStatus);
    assertNull(decoded.optNested);
    assertNull(decoded.optList);
    assertNull(decoded.optMap);
    assertEquals(allNulls, decoded);

    // Sparse nulls & zero nulls.
    NullableWithDefaultsPojo nonNull = new NullableWithDefaultsPojo();
    nonNull.requiredId = -9L;
    byte[] nonNullBytes = encode(coder, nonNull);
    assertArrayEquals(encode(rowCoder, coder.getToRowFunction().apply(nonNull)), nonNullBytes);
    assertEquals(nonNull, coder.decode(new ByteArrayInputStream(nonNullBytes)));
    assertEquals(nonNullBytes.length, observeSize(coder, nonNull));
  }

  @Test
  public void testFluentJavaBeanAndSingleGetterInvocation() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<FluentCountingBean> coder = registry.getSchemaCoder(FluentCountingBean.class);
    assertTrue("Expected DirectSchemaCoder for JavaBean", coder.hasDirectCoder());
    RowCoder rowCoder = RowCoder.of(coder.getSchema());

    FluentCountingBean bean = new FluentCountingBean().setId(7).setName("hello");
    bean.setCount(null);
    bean.setTags(Arrays.asList("x", "y"));
    bean.setMetrics(ImmutableMap.of("m1", 10L));

    bean.nameGetterCalls.set(0);
    byte[] directBytes = encode(coder, bean);
    assertEquals(
        "Nullable JavaBean getter must be invoked exactly once", 1, bean.nameGetterCalls.get());

    byte[] rowBytes = encode(rowCoder, coder.getToRowFunction().apply(bean));
    assertArrayEquals(rowBytes, directBytes);
    assertEquals(directBytes.length, observeSize(coder, bean));

    FluentCountingBean decoded = coder.decode(new ByteArrayInputStream(directBytes));
    assertEquals(bean, decoded);
    assertNull(decoded.getCount());

    // Now test null name overwrites "default-name" constructor initializer.
    bean.setName(null);
    bean.setCount(99L);
    bean.nameGetterCalls.set(0);
    byte[] nullNameBytes = encode(coder, bean);
    assertEquals(1, bean.nameGetterCalls.get());
    FluentCountingBean decodedNull = coder.decode(new ByteArrayInputStream(nullNameBytes));
    assertNull(decodedNull.getName());
    assertEquals(Long.valueOf(99L), decodedNull.getCount());
    assertEquals(nullNameBytes.length, observeSize(coder, bean));
  }

  @Test
  public void testStaticEncodingAndEncodingPositionOverride() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    Schema baseSchema = registry.getSchema(OrderedPojo.class);
    UUID uuid = UUID.randomUUID();
    Schema reordered =
        Schema.builder()
            .addStringField("alpha")
            .addInt32Field("beta")
            .addNullableStringField("gamma")
            .addInt64Field("delta")
            .build();
    reordered.setUUID(uuid);
    RowCoder.overrideEncodingPositions(
        uuid, ImmutableMap.of("delta", 0, "gamma", 1, "alpha", 2, "beta", 3));

    JavaFieldSchema provider = new JavaFieldSchema();
    SchemaCoder<OrderedPojo> coder =
        SchemaCoder.of(
            reordered,
            org.apache.beam.sdk.values.TypeDescriptor.of(OrderedPojo.class),
            provider
            .new ToRowWithValueGetters<>(
                reordered, org.apache.beam.sdk.values.TypeDescriptor.of(OrderedPojo.class)),
            provider.fromRowFunction(TypeDescriptor.of(OrderedPojo.class)));
    assertNotNull(baseSchema);

    // Also test direct static_encoding with NestedItem.
    Schema staticSchema =
        Schema.builder()
            .addStringField("label")
            .addInt32Field("qty")
            .addDoubleField("price")
            .setOptions(
                Schema.Options.builder()
                    .setOption("beam:option:row:static_encoding", FieldType.BOOLEAN, true)
                    .build())
            .build();
    SchemaCoder<NestedItem> staticCoder =
        SchemaCoder.of(
            staticSchema,
            org.apache.beam.sdk.values.TypeDescriptor.of(NestedItem.class),
            provider
            .new ToRowWithValueGetters<>(
                staticSchema, org.apache.beam.sdk.values.TypeDescriptor.of(NestedItem.class)),
            provider.fromRowFunction(TypeDescriptor.of(NestedItem.class)));
    assertTrue("Expected DirectSchemaCoder for static encoding", staticCoder.hasDirectCoder());
    NestedItem item = new NestedItem("apple", 5, 1.5);
    byte[] directStatic = encode(staticCoder, item);
    byte[] rowStatic =
        encode(RowCoder.of(staticSchema), staticCoder.getToRowFunction().apply(item));
    assertArrayEquals(rowStatic, directStatic);
    assertEquals(item, staticCoder.decode(new ByteArrayInputStream(directStatic)));
    assertEquals(directStatic.length, observeSize(staticCoder, item));

    // Verify overrideEncodingPositions bytes match RowCoder for reordered schema.
    OrderedPojo op = new OrderedPojo();
    op.alpha = "hi";
    op.beta = 42;
    op.gamma = null;
    op.delta = 999L;
    byte[] directReordered = encode(coder, op);
    byte[] rowReordered = encode(RowCoder.of(reordered), coder.getToRowFunction().apply(op));
    assertArrayEquals(rowReordered, directReordered);
    assertTrue(coder.hasDirectCoder());
    OrderedPojo decOp = coder.decode(new ByteArrayInputStream(directReordered));
    assertEquals("hi", decOp.alpha);
    assertEquals(42, decOp.beta);
    assertNull(decOp.gamma);
    assertEquals(999L, decOp.delta);
    assertEquals(directReordered.length, observeSize(coder, op));
  }

  @Test
  public void testSchemaEvolutionAndOversizedNullBitmap() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<SmallPojoV2> coderV2 = registry.getSchemaCoder(SmallPojoV2.class);
    assertTrue(coderV2.hasDirectCoder());

    // Write a 2-field stream (older schema missing field 'c').
    Schema v1Schema =
        Schema.builder().addNullableInt32Field("a").addNullableStringField("b").build();
    Row v1Row = Row.withSchema(v1Schema).addValues(123, "old").build();
    byte[] v1Bytes = encode(RowCoder.of(v1Schema), v1Row);

    SmallPojoV2 decoded = coderV2.decode(new ByteArrayInputStream(v1Bytes));
    assertEquals(Integer.valueOf(123), decoded.a);
    assertEquals("old", decoded.b);
    assertNull(decoded.c);

    // Oversized null bitmap (10 bytes all zero except bit 1 => 'b' is null).
    ByteArrayOutputStream padded = new ByteArrayOutputStream();
    VarInt.encode(3, padded);
    VarInt.encode(10, padded);
    byte[] nullBytes = new byte[10];
    nullBytes[0] = 0x02; // field 1 ('b') is null
    padded.write(nullBytes);
    VarInt.encode(77, padded); // a = 77
    VarInt.encode(555L, padded); // c = 555
    SmallPojoV2 decodedPadded = coderV2.decode(new ByteArrayInputStream(padded.toByteArray()));
    assertEquals(Integer.valueOf(77), decodedPadded.a);
    assertNull(decodedPadded.b);
    assertEquals(Long.valueOf(555L), decodedPadded.c);
  }

  @Test
  public void testErrorCasesAndSerialization() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<NestedItem> coder = registry.getSchemaCoder(NestedItem.class);
    assertTrue(coder.hasDirectCoder());

    // Round-trip Java serialization of SchemaCoder clears transient directCoder & restores
    // seamlessly.
    SchemaCoder<NestedItem> cloned = SerializableUtils.clone(coder);
    assertEquals(coder, cloned);
    assertEquals(coder.hashCode(), cloned.hashCode());
    NestedItem item = new NestedItem("box", 3, 9.99);
    byte[] bytes = encode(cloned, item);
    assertEquals(item, cloned.decode(new ByteArrayInputStream(bytes)));
    assertTrue(cloned.hasDirectCoder());

    // Null top-level value throws CoderException.
    assertThrows(CoderException.class, () -> coder.encode(null, new ByteArrayOutputStream()));

    // Null in non-nullable field throws RuntimeException matching RowWithGetters.
    NestedItem nullLabel = new NestedItem(null, 1, 2.0);
    RuntimeException ex =
        assertThrows(
            RuntimeException.class, () -> coder.encode(nullLabel, new ByteArrayOutputStream()));
    assertTrue(ex.getMessage().contains("Null value set on non-nullable field"));

    // Truncated stream throws CoderException / IOException.
    byte[] truncated = Arrays.copyOf(bytes, bytes.length - 2);
    assertThrows(IOException.class, () -> coder.decode(new ByteArrayInputStream(truncated)));

    // DirectSchemaCoder inherits Coder.isRegisterByteSizeObserverCheap -> false so callers sample
    // records instead of running per-element byte-size scans.
    assertFalse(coder.isRegisterByteSizeObserverCheap(null));
    assertFalse(coder.isRegisterByteSizeObserverCheap(item));
    NestedItem longStr = new NestedItem(repeatChar('z', 2000), 1, 2.0);
    assertFalse(coder.isRegisterByteSizeObserverCheap(longStr));

    // Invalid enum ordinal check.
    assertThrows(
        CoderException.class,
        () -> DirectSchemaCoderGenerator.enumConstantForOrdinal(Status.class, -1));
    assertThrows(
        CoderException.class,
        () -> DirectSchemaCoderGenerator.enumConstantForOrdinal(Status.class, 99));

    // Null elements inside non-nullable list/map throw CoderException both directly and through
    // generated direct coders (also exercising scratch-pool release in try/catch on exception).
    byte[] scratch = new byte[256];
    assertThrows(
        CoderException.class,
        () ->
            RowWireCodec.packStringCollection(
                Arrays.asList("ok", null), scratch, 0, new ByteArrayOutputStream()));
    Map<String, Long> nullValMap = new HashMap<>();
    nullValMap.put("k", null);
    assertThrows(
        CoderException.class,
        () -> RowWireCodec.packStringLongMap(nullValMap, scratch, 0, new ByteArrayOutputStream()));

    SchemaCoder<NonNullCollectionPojo> collCoder =
        registry.getSchemaCoder(NonNullCollectionPojo.class);
    assertTrue(collCoder.hasDirectCoder());
    NonNullCollectionPojo badList =
        new NonNullCollectionPojo(Arrays.asList("ok", null), Collections.singletonMap("a", 1L));
    assertThrows(CoderException.class, () -> encode(collCoder, badList));
    NonNullCollectionPojo badMap =
        new NonNullCollectionPojo(Collections.singletonList("ok"), nullValMap);
    assertThrows(CoderException.class, () -> encode(collCoder, badMap));
    // Verify subsequent valid encode on the same thread succeeds cleanly after scratch release.
    NonNullCollectionPojo goodColl =
        new NonNullCollectionPojo(Arrays.asList("x", "y"), Collections.singletonMap("k", 42L));
    assertEquals(goodColl, collCoder.decode(new ByteArrayInputStream(encode(collCoder, goodColl))));
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class NonNullCollectionPojo {
    public List<String> tags;
    public Map<String, Long> counts;

    public NonNullCollectionPojo() {}

    public NonNullCollectionPojo(List<String> tags, Map<String, Long> counts) {
      this.tags = tags;
      this.counts = counts;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof NonNullCollectionPojo)) {
        return false;
      }
      NonNullCollectionPojo that = (NonNullCollectionPojo) o;
      return Objects.equals(tags, that.tags) && Objects.equals(counts, that.counts);
    }

    @Override
    public int hashCode() {
      return Objects.hash(tags, counts);
    }
  }

  private static class HiddenBase {
    public String baseName;
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class PublicSubOfHiddenBase extends HiddenBase {
    public int count;

    public PublicSubOfHiddenBase() {}

    public PublicSubOfHiddenBase(String baseName, int count) {
      this.baseName = baseName;
      this.count = count;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof PublicSubOfHiddenBase)) {
        return false;
      }
      PublicSubOfHiddenBase that = (PublicSubOfHiddenBase) o;
      return count == that.count && Objects.equals(baseName, that.baseName);
    }

    @Override
    public int hashCode() {
      return Objects.hash(baseName, count);
    }
  }

  private enum HiddenEnum {
    ALPHA,
    BETA
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class PojoWithPrivateEnum {
    public HiddenEnum kind;
    public int value;

    public PojoWithPrivateEnum() {}

    public PojoWithPrivateEnum(HiddenEnum kind, int value) {
      this.kind = kind;
      this.value = value;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof PojoWithPrivateEnum)) {
        return false;
      }
      PojoWithPrivateEnum that = (PojoWithPrivateEnum) o;
      return kind == that.kind && value == that.value;
    }

    @Override
    public int hashCode() {
      return Objects.hash(kind, value);
    }
  }

  @DefaultSchema(JavaBeanSchema.class)
  public static class ReentrantBean {
    private static final Schema INNER_SCHEMA =
        Schema.builder().addStringField("k").addInt64Field("v").build();
    private static final RowCoder INNER_CODER = RowCoder.of(INNER_SCHEMA);

    private String prefix;
    private String innerTag;
    private long suffix;

    public ReentrantBean() {}

    public ReentrantBean(String prefix, String innerTag, long suffix) {
      this.prefix = prefix;
      this.innerTag = innerTag;
      this.suffix = suffix;
    }

    public String getPrefix() {
      return prefix;
    }

    public void setPrefix(String prefix) {
      this.prefix = prefix;
    }

    public String getInnerTag() {
      // Trigger nested RowCoder.encode on the same thread mid-encoding to verify re-entrant
      // ScratchPool safety.
      try {
        Row inner = Row.withSchema(INNER_SCHEMA).addValues("reentrant-" + innerTag, 999L).build();
        ByteArrayOutputStream innerOut = new ByteArrayOutputStream();
        INNER_CODER.encode(inner, innerOut);
        Row decoded = INNER_CODER.decode(new ByteArrayInputStream(innerOut.toByteArray()));
        if (!inner.equals(decoded)) {
          throw new IllegalStateException("Reentrant inner round-trip mismatch");
        }
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
      return innerTag;
    }

    public void setInnerTag(String innerTag) {
      this.innerTag = innerTag;
    }

    public long getSuffix() {
      return suffix;
    }

    public void setSuffix(long suffix) {
      this.suffix = suffix;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof ReentrantBean)) {
        return false;
      }
      ReentrantBean that = (ReentrantBean) o;
      return suffix == that.suffix
          && Objects.equals(prefix, that.prefix)
          && Objects.equals(innerTag, that.innerTag);
    }

    @Override
    public int hashCode() {
      return Objects.hash(prefix, innerTag, suffix);
    }
  }

  private static final class CountingObservableCollection<T>
      extends ElementByteSizeObservableIterable<T, ElementByteSizeObservableIterator<T>>
      implements java.util.Collection<T> {
    private final List<T> elements;
    final AtomicInteger createIteratorCalls = new AtomicInteger();

    CountingObservableCollection(List<T> elements) {
      this.elements = elements;
    }

    @Override
    protected ElementByteSizeObservableIterator<T> createIterator() {
      createIteratorCalls.incrementAndGet();
      Iterator<T> it = elements.iterator();
      return new ElementByteSizeObservableIterator<T>() {
        @Override
        public boolean hasNext() {
          return it.hasNext();
        }

        @Override
        public T next() {
          T v = it.next();
          notifyValueReturned(16L);
          return v;
        }
      };
    }

    @Override
    public int size() {
      return elements.size();
    }

    @Override
    public boolean isEmpty() {
      return elements.isEmpty();
    }

    @Override
    public boolean contains(Object o) {
      return elements.contains(o);
    }

    @Override
    public Object[] toArray() {
      return elements.toArray();
    }

    @Override
    public <ElemT> ElemT[] toArray(ElemT[] a) {
      return elements.toArray(a);
    }

    @Override
    public boolean add(T e) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean remove(Object o) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean containsAll(java.util.Collection<?> c) {
      return elements.containsAll(c);
    }

    @Override
    public boolean addAll(java.util.Collection<? extends T> c) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean removeAll(java.util.Collection<?> c) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean retainAll(java.util.Collection<?> c) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void clear() {
      throw new UnsupportedOperationException();
    }
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class ObservableIterablePojo {
    public java.util.Collection<String> tags;
    public java.util.Collection<NestedItem> items;

    public ObservableIterablePojo() {}
  }

  @Test
  public void testReentrantEncodeDoesNotCorruptScratchBuffer() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<ReentrantBean> coder = registry.getSchemaCoder(ReentrantBean.class);
    assertTrue(coder.hasDirectCoder());
    ReentrantBean bean = new ReentrantBean("outer-prefix-abcdef", "mid-payload", 0x123456789L);
    byte[] directBytes = encode(coder, bean);
    RowCoder rowCoder = RowCoder.of(coder.getSchema());
    byte[] rowBytes = encode(rowCoder, coder.getToRowFunction().apply(bean));
    assertArrayEquals(rowBytes, directBytes);
    assertEquals(bean, coder.decode(new ByteArrayInputStream(directBytes)));
  }

  @Test
  public void testNonPublicSuperclassAndPrivateEnumFallbackGracefully() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<PublicSubOfHiddenBase> subCoder =
        registry.getSchemaCoder(PublicSubOfHiddenBase.class);
    assertFalse(
        "Non-public superclass should fall back from direct coder", subCoder.hasDirectCoder());
    PublicSubOfHiddenBase sub = new PublicSubOfHiddenBase("inherited", 42);
    byte[] subBytes = encode(subCoder, sub);
    assertEquals(sub, subCoder.decode(new ByteArrayInputStream(subBytes)));
    assertArrayEquals(
        encode(RowCoder.of(subCoder.getSchema()), subCoder.getToRowFunction().apply(sub)),
        subBytes);

    SchemaCoder<PojoWithPrivateEnum> enumCoder = registry.getSchemaCoder(PojoWithPrivateEnum.class);
    assertFalse(
        "Private enum field should fall back from direct coder", enumCoder.hasDirectCoder());
    PojoWithPrivateEnum pe = new PojoWithPrivateEnum(HiddenEnum.BETA, 7);
    byte[] enumBytes = encode(enumCoder, pe);
    assertEquals(pe, enumCoder.decode(new ByteArrayInputStream(enumBytes)));
    assertArrayEquals(
        encode(RowCoder.of(enumCoder.getSchema()), enumCoder.getToRowFunction().apply(pe)),
        enumBytes);
  }

  @Test
  public void testDirectSchemaCoderLazyObservableIterable() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<ObservableIterablePojo> coder =
        registry.getSchemaCoder(ObservableIterablePojo.class);
    assertTrue("Expected DirectSchemaCoder for ObservableIterablePojo", coder.hasDirectCoder());
    ObservableIterablePojo pojo = new ObservableIterablePojo();
    CountingObservableCollection<String> tags =
        new CountingObservableCollection<>(Arrays.asList("a", "b", "c"));
    CountingObservableCollection<NestedItem> items =
        new CountingObservableCollection<>(
            Arrays.asList(new NestedItem("x", 1, 1.0), new NestedItem("y", 2, 2.0)));
    pojo.tags = tags;
    pojo.items = items;

    assertFalse(coder.isRegisterByteSizeObserverCheap(pojo));
    AtomicLong observedTotal = new AtomicLong();
    ElementByteSizeObserver obs =
        new ElementByteSizeObserver() {
          @Override
          protected void reportElementSize(long elementByteSize) {
            observedTotal.addAndGet(elementByteSize);
          }
        };
    coder.registerByteSizeObserver(pojo, obs);
    assertTrue("Expected lazy byte-size observation", obs.getIsLazy());
    assertEquals("Should not iterate tags eagerly", 0, tags.createIteratorCalls.get());
    assertEquals("Should not iterate items eagerly", 0, items.createIteratorCalls.get());

    // Drain both observable collections and advance the observer to confirm total lazy size:
    // row header (fieldCount=2 -> 1 byte, nullByteLen=0 -> 1 byte)
    // + tags (4-byte collection count + 3 * 16L notified per element)
    // + items (4-byte collection count + 2 * 16L notified per element).
    for (String ignored : tags) {}
    for (NestedItem ignored : items) {}
    obs.advance();
    assertEquals(1, tags.createIteratorCalls.get());
    assertEquals(1, items.createIteratorCalls.get());
    assertEquals(2L + 4L + (3 * 16L) + 4L + (2 * 16L), observedTotal.get());

    byte[] encoded = encode(coder, pojo);
    ObservableIterablePojo decoded = coder.decode(new ByteArrayInputStream(encoded));
    assertEquals(Arrays.asList("a", "b", "c"), new ArrayList<>(decoded.tags));
    assertEquals(
        Arrays.asList(new NestedItem("x", 1, 1.0), new NestedItem("y", 2, 2.0)),
        new ArrayList<>(decoded.items));
  }

  @Test
  public void testNonDirectSchemaCoderNullByteSizeCheap() {
    Schema schema = Schema.builder().addStringField("s").build();
    SchemaCoder<String> customCoder =
        SchemaCoder.of(
            schema,
            TypeDescriptor.of(String.class),
            s -> Row.withSchema(schema).addValues(s).build(),
            r -> r.getString(0));
    assertFalse(customCoder.hasDirectCoder());
    assertFalse(customCoder.isRegisterByteSizeObserverCheap(null));
  }

  @Test
  public void testConcurrentThreadSafetyOfScratchBuffer() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<RichPojo> coder = registry.getSchemaCoder(RichPojo.class);
    RowCoder rowCoder = RowCoder.of(coder.getSchema());

    int threads = 8;
    int iterations = 1000;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      List<Future<Void>> futures = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        final int tid = t;
        futures.add(
            pool.submit(
                (Callable<Void>)
                    () -> {
                      for (int i = 0; i < iterations; i++) {
                        RichPojo p =
                            sampleRichPojo(
                                (i % 3 == 0 ? "ascii-" : "café-") + tid + "-" + i,
                                BigDecimal.valueOf((long) tid * 1000 - i, i % 5),
                                tid * 100 - i,
                                ((long) i << 20) ^ tid);
                        byte[] direct = encode(coder, p);
                        byte[] expected = encode(rowCoder, coder.getToRowFunction().apply(p));
                        assertArrayEquals(expected, direct);
                        RichPojo decoded = coder.decode(new ByteArrayInputStream(direct));
                        assertEquals(p, decoded);
                      }
                      return null;
                    }));
      }
      for (Future<Void> f : futures) {
        f.get();
      }
    } finally {
      pool.shutdownNow();
    }
  }

  public static class LocalDateTimePojo {
    public LocalDateTime ts;

    public LocalDateTimePojo() {}

    public LocalDateTimePojo(LocalDateTime ts) {
      this.ts = ts;
    }
  }

  @Test
  public void testDateTimePrecisionAndEnumHelperGuards() throws Exception {
    assertThrows(
        CoderException.class,
        () -> DirectSchemaCoderGenerator.enumConstantForOrdinal(String.class, 0));

    // Precision < 9 DateTime logical type must preserve precision validation instead of taking the
    // unvalidated LOCAL_DATETIME direct path.
    Schema millisSchema =
        Schema.builder()
            .addLogicalTypeField("ts", org.apache.beam.sdk.schemas.logicaltypes.DateTime.of(3))
            .build();
    JavaFieldSchema provider = new JavaFieldSchema();
    TypeDescriptor<LocalDateTimePojo> td = TypeDescriptor.of(LocalDateTimePojo.class);
    SchemaCoder<LocalDateTimePojo> coder =
        SchemaCoder.of(
            millisSchema,
            td,
            provider.new ToRowWithValueGetters<>(millisSchema, td),
            provider.fromRowFunction(td));
    assertFalse(coder.hasDirectCoder());

    LocalDateTimePojo validMillis =
        new LocalDateTimePojo(LocalDateTime.of(2026, 6, 15, 10, 20, 30, 123_000_000));
    byte[] bytes = encode(coder, validMillis);
    assertEquals(validMillis.ts, coder.decode(new ByteArrayInputStream(bytes)).ts);

    LocalDateTimePojo invalidNanos =
        new LocalDateTimePojo(LocalDateTime.of(2026, 6, 15, 10, 20, 30, 123_456_789));
    RuntimeException precisionEx =
        assertThrows(RuntimeException.class, () -> encode(coder, invalidNanos));
    assertTrue(precisionEx.getMessage().contains("precision 3"));
  }

  public static class JodaDateTimePojo {
    public org.joda.time.DateTime jodaDateTime;
    public @Nullable org.joda.time.DateTime nullableJodaDateTime;

    public JodaDateTimePojo() {}

    public JodaDateTimePojo(
        org.joda.time.DateTime jodaDateTime,
        @Nullable org.joda.time.DateTime nullableJodaDateTime) {
      this.jodaDateTime = jodaDateTime;
      this.nullableJodaDateTime = nullableJodaDateTime;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof JodaDateTimePojo)) {
        return false;
      }
      JodaDateTimePojo that = (JodaDateTimePojo) o;
      return Objects.equals(jodaDateTime, that.jodaDateTime)
          && Objects.equals(nullableJodaDateTime, that.nullableJodaDateTime);
    }

    @Override
    public int hashCode() {
      return Objects.hash(jodaDateTime, nullableJodaDateTime);
    }
  }

  public static class MicrosInstantPojo {
    public java.time.Instant ts;

    public MicrosInstantPojo() {}

    public MicrosInstantPojo(java.time.Instant ts) {
      this.ts = ts;
    }
  }

  @Test
  public void testJodaDateTimeAndMicrosInstantGuard() throws Exception {
    // 1. org.joda.time.DateTime (JODA_DATETIME) uses the direct coder with exact wire parity.
    Schema jodaSchema =
        Schema.builder()
            .addDateTimeField("jodaDateTime")
            .addNullableDateTimeField("nullableJodaDateTime")
            .build();
    JavaFieldSchema provider = new JavaFieldSchema();
    TypeDescriptor<JodaDateTimePojo> jodaTd = TypeDescriptor.of(JodaDateTimePojo.class);
    SchemaCoder<JodaDateTimePojo> jodaCoder =
        SchemaCoder.of(
            jodaSchema,
            jodaTd,
            provider.new ToRowWithValueGetters<>(jodaSchema, jodaTd),
            provider.fromRowFunction(jodaTd));
    assertTrue("Expected DirectSchemaCoder for JodaDateTimePojo", jodaCoder.hasDirectCoder());
    RowCoder jodaRowCoder = RowCoder.of(jodaSchema);

    JodaDateTimePojo[] cases =
        new JodaDateTimePojo[] {
          new JodaDateTimePojo(
              new org.joda.time.DateTime(0L), new org.joda.time.DateTime(1_700_000_000_123L)),
          // Pre-1970 negative timestamp and non-UTC Joda DateTime encoding parity.
          new JodaDateTimePojo(
              new org.joda.time.DateTime(-86_400_001L, DateTimeZone.forOffsetHours(-7)), null),
          new JodaDateTimePojo(
              new org.joda.time.DateTime(2_000_000_000_999L, DateTimeZone.UTC),
              new org.joda.time.DateTime(-1L, DateTimeZone.UTC)),
        };

    for (JodaDateTimePojo p : cases) {
      byte[] directBytes = encode(jodaCoder, p);
      Row asRow = jodaCoder.getToRowFunction().apply(p);
      byte[] rowBytes = encode(jodaRowCoder, asRow);
      assertArrayEquals(rowBytes, directBytes);

      JodaDateTimePojo expected =
          jodaCoder
              .getFromRowFunction()
              .apply(jodaRowCoder.decode(new ByteArrayInputStream(rowBytes)));
      JodaDateTimePojo directDecoded = jodaCoder.decode(new ByteArrayInputStream(directBytes));
      assertEquals(expected, directDecoded);
      assertEquals(expected, jodaCoder.decode(new ByteArrayInputStream(rowBytes)));
      assertEquals(directBytes.length, observeSize(jodaCoder, p));
      assertEquals(rowBytes.length, observeSize(jodaRowCoder, asRow));
    }

    // 2. MicrosInstant must fall back because JavaFieldSchema/ByteBuddyUtils maps java.time.Instant
    // to NanosInstant (not MicrosInstant), so a direct MicrosInstant path would diverge from
    // GetterBasedSchemaProvider's toRow/fromRow functions.
    Schema microsSchema = Schema.builder().addLogicalTypeField("ts", new MicrosInstant()).build();
    TypeDescriptor<MicrosInstantPojo> microsTd = TypeDescriptor.of(MicrosInstantPojo.class);
    SchemaCoder<MicrosInstantPojo> microsCoder =
        SchemaCoder.of(
            microsSchema,
            microsTd,
            provider.new ToRowWithValueGetters<>(microsSchema, microsTd),
            provider.fromRowFunction(microsTd));
    assertFalse(
        "Expected fallback for MicrosInstant on JavaFieldSchema", microsCoder.hasDirectCoder());
  }

  private static Class<?> generateNullableStringPojoClass(String className, int fieldCount) {
    DynamicType.Builder<Object> builder =
        new ByteBuddy().subclass(Object.class).name(className).modifiers(Visibility.PUBLIC);
    AnnotationDescription nullable = AnnotationDescription.Builder.ofType(Nullable.class).build();
    for (int i = 0; i < fieldCount; i++) {
      builder =
          builder
              .defineField(String.format("f%02d", i), String.class, Visibility.PUBLIC)
              .annotateField(nullable);
    }
    return builder
        .make()
        .load(
            DirectSchemaCoderTest.class.getClassLoader(),
            getClassLoadingStrategy(DirectSchemaCoderTest.class))
        .getLoaded();
  }

  private static Class<?> generateMixedByteAndNullableIntPojoClass(
      String className, int byteFieldCount, int nullableIntFieldCount) {
    DynamicType.Builder<Object> builder =
        new ByteBuddy().subclass(Object.class).name(className).modifiers(Visibility.PUBLIC);
    AnnotationDescription nullable = AnnotationDescription.Builder.ofType(Nullable.class).build();
    for (int i = 0; i < byteFieldCount; i++) {
      builder = builder.defineField(String.format("f%03d", i), byte.class, Visibility.PUBLIC);
    }
    for (int i = 0; i < nullableIntFieldCount; i++) {
      builder =
          builder
              .defineField(
                  String.format("f%03d", byteFieldCount + i), Integer.class, Visibility.PUBLIC)
              .annotateField(nullable);
    }
    return builder
        .make()
        .load(
            DirectSchemaCoderTest.class.getClassLoader(),
            getClassLoadingStrategy(DirectSchemaCoderTest.class))
        .getLoaded();
  }

  @Test
  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testWide64And65Fields() throws Exception {
    // 1. 64-field POJO: exercises the 33..64-field DecodeImpl/EncodeImpl branch (8-byte null mask,
    // including bit 63 null).
    Class<?> pojo64Class =
        generateNullableStringPojoClass(
            DirectSchemaCoderTest.class.getPackage().getName() + ".DirectPojo64Test", 64);
    JavaFieldSchema provider = new JavaFieldSchema();
    TypeDescriptor td64 = TypeDescriptor.of(pojo64Class);
    Schema schema64 = provider.schemaFor(td64);
    assertEquals(64, schema64.getFieldCount());
    SchemaCoder coder64 =
        SchemaCoder.of(
            schema64, td64, provider.toRowFunction(td64), provider.fromRowFunction(td64));
    assertTrue("Expected DirectSchemaCoder for 64-field POJO", coder64.hasDirectCoder());
    RowCoder rowCoder64 = RowCoder.of(schema64);

    // Map encoding position -> Field so we can deterministically null bits 0, 31, 32, and 63.
    Field[] fieldsByPos = new Field[64];
    for (int i = 0; i < 64; i++) {
      fieldsByPos[i] = pojo64Class.getField(schema64.getField(i).getName());
    }

    int[][] nullBitSets =
        new int[][] {
          new int[] {}, // all non-null (nullByteLen == 0)
          new int[] {0}, // lowest bit null
          new int[] {31, 32}, // 32-bit boundary bits null
          new int[] {63}, // highest bit (bit 63) null
          new int[] {0, 31, 32, 63}, // mixed high + low null bits
        };

    for (int[] nullPositions : nullBitSets) {
      Object instance = pojo64Class.getDeclaredConstructor().newInstance();
      for (int i = 0; i < 64; i++) {
        fieldsByPos[i].set(instance, "val-" + i);
      }
      for (int nullPos : nullPositions) {
        fieldsByPos[nullPos].set(instance, null);
      }
      byte[] directBytes = encode(coder64, instance);
      Row asRow = (Row) coder64.getToRowFunction().apply(instance);
      byte[] rowBytes = encode(rowCoder64, asRow);
      assertArrayEquals(rowBytes, directBytes);

      Object decoded = coder64.decode(new ByteArrayInputStream(directBytes));
      for (int i = 0; i < 64; i++) {
        assertEquals(fieldsByPos[i].get(instance), fieldsByPos[i].get(decoded));
      }
      Object fromRowBytes = coder64.decode(new ByteArrayInputStream(rowBytes));
      for (int i = 0; i < 64; i++) {
        assertEquals(fieldsByPos[i].get(instance), fieldsByPos[i].get(fromRowBytes));
      }
      assertEquals(directBytes.length, observeSize(coder64, instance));
      assertEquals(rowBytes.length, observeSize(rowCoder64, asRow));
    }

    // All 64 fields null.
    Object allNull = pojo64Class.getDeclaredConstructor().newInstance();
    byte[] allNullDirect = encode(coder64, allNull);
    byte[] allNullRow = encode(rowCoder64, (Row) coder64.getToRowFunction().apply(allNull));
    assertArrayEquals(allNullRow, allNullDirect);
    Object allNullDecoded = coder64.decode(new ByteArrayInputStream(allNullDirect));
    for (int i = 0; i < 64; i++) {
      assertNull(fieldsByPos[i].get(allNullDecoded));
    }
    assertEquals(allNullDirect.length, observeSize(coder64, allNull));

    // 2. 65-field POJO: uses the chunked DirectSchemaCoder path (>64..512 fields).
    Class<?> pojo65Class =
        generateNullableStringPojoClass(
            DirectSchemaCoderTest.class.getPackage().getName() + ".DirectPojo65Test", 65);
    TypeDescriptor td65 = TypeDescriptor.of(pojo65Class);
    Schema schema65 = provider.schemaFor(td65);
    assertEquals(65, schema65.getFieldCount());
    SchemaCoder coder65 =
        SchemaCoder.of(
            schema65, td65, provider.toRowFunction(td65), provider.fromRowFunction(td65));
    assertTrue("Expected chunked DirectSchemaCoder for 65-field POJO", coder65.hasDirectCoder());

    Object instance65 = pojo65Class.getDeclaredConstructor().newInstance();
    Field f64 = pojo65Class.getField("f64");
    f64.set(instance65, "sixty-fifth");
    byte[] bytes65 = encode(coder65, instance65);
    Object decoded65 = coder65.decode(new ByteArrayInputStream(bytes65));
    assertEquals("sixty-fifth", f64.get(decoded65));
  }

  /** Public base class with a package-private field to test split-ClassLoader fallback. */
  public static class SplitLoaderBase {
    int pkgField;
  }

  /** Package-private enum to test split-ClassLoader isClassAccessibleFrom check. */
  enum SplitLoaderPkgPrivateEnum {
    ALPHA,
    BETA
  }

  /**
   * Same-ClassLoader subclass control verifying package-private access succeeds when loaders match.
   */
  public static class SameLoaderChildPojo extends SplitLoaderBase {
    public SameLoaderChildPojo() {}
  }

  @Test
  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testPackagePrivateMemberInDifferentClassLoaderFallsBack() throws Exception {
    JavaFieldSchema provider = new JavaFieldSchema();

    // Positive control: same package and same ClassLoader succeeds with direct coder.
    Schema pkgFieldSchema = Schema.builder().addInt32Field("pkgField").build();
    TypeDescriptor<SameLoaderChildPojo> sameTd = TypeDescriptor.of(SameLoaderChildPojo.class);
    Coder<?> directSameLoader =
        DirectSchemaCoderGenerator.tryGenerate(
            pkgFieldSchema,
            sameTd,
            provider.new ToRowWithValueGetters<>(pkgFieldSchema, sameTd),
            provider.fromRowFunction(sameTd));
    assertNotNull(
        "Same-package same-ClassLoader package-private member should use direct coder",
        directSameLoader);

    // 1. Package-private member declared on base class in parent ClassLoader.
    String childName = DirectSchemaCoderTest.class.getPackage().getName() + ".SplitLoaderChildPojo";
    DynamicType.Unloaded<SplitLoaderBase> unloaded =
        new ByteBuddy()
            .subclass(SplitLoaderBase.class)
            .name(childName)
            .modifiers(Visibility.PUBLIC)
            .make();
    ByteArrayClassLoader childLoader =
        new ByteArrayClassLoader(
            SplitLoaderBase.class.getClassLoader(),
            Collections.singletonMap(childName, unloaded.getBytes()));
    Class<?> childClass = childLoader.loadClass(childName);
    assertEquals(SplitLoaderBase.class.getPackage().getName(), childClass.getPackage().getName());
    assertFalse(childClass.getClassLoader() == SplitLoaderBase.class.getClassLoader());

    TypeDescriptor td = TypeDescriptor.of(childClass);
    Coder<?> direct =
        DirectSchemaCoderGenerator.tryGenerate(
            pkgFieldSchema,
            td,
            provider.new ToRowWithValueGetters<>(pkgFieldSchema, td),
            provider.fromRowFunction(td));
    assertNull(
        "Package-private member on base class in different ClassLoader must fall back", direct);

    // 2. Public field referencing a package-private enum in parent ClassLoader.
    String enumChildName =
        DirectSchemaCoderTest.class.getPackage().getName() + ".SplitLoaderPkgEnumChildPojo";
    DynamicType.Unloaded<Object> unloadedEnumChild =
        new ByteBuddy()
            .subclass(Object.class)
            .name(enumChildName)
            .modifiers(Visibility.PUBLIC)
            .defineField("e", SplitLoaderPkgPrivateEnum.class, Visibility.PUBLIC)
            .make();
    ByteArrayClassLoader enumChildLoader =
        new ByteArrayClassLoader(
            SplitLoaderPkgPrivateEnum.class.getClassLoader(),
            Collections.singletonMap(enumChildName, unloadedEnumChild.getBytes()));
    Class<?> enumChildClass = enumChildLoader.loadClass(enumChildName);
    assertEquals(
        SplitLoaderPkgPrivateEnum.class.getPackage().getName(),
        enumChildClass.getPackage().getName());
    assertFalse(
        enumChildClass.getClassLoader() == SplitLoaderPkgPrivateEnum.class.getClassLoader());

    TypeDescriptor enumTd = TypeDescriptor.of(enumChildClass);
    Schema enumSchema = provider.schemaFor(enumTd);
    Coder<?> directEnum =
        DirectSchemaCoderGenerator.tryGenerate(
            enumSchema,
            enumTd,
            provider.new ToRowWithValueGetters<>(enumSchema, enumTd),
            provider.fromRowFunction(enumTd));
    assertNull("Package-private enum type in different ClassLoader must fall back", directEnum);
  }

  @Test
  public void testSchemaCoderPinnedSerialVersionUID() throws Exception {
    assertEquals(
        1411400112479973484L, ObjectStreamClass.lookup(SchemaCoder.class).getSerialVersionUID());
    assertEquals(
        4458694468802755848L, ObjectStreamClass.lookup(RowCoder.class).getSerialVersionUID());

    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<NestedItem> coder = registry.getSchemaCoder(NestedItem.class);
    SchemaCoder<NestedItem> cloned = SerializableUtils.clone(coder);
    assertTrue(cloned.hasDirectCoder());
    NestedItem item = new NestedItem("suid", 7, 3.5);
    byte[] bytes = encode(cloned, item);
    assertEquals(item, coder.decode(new ByteArrayInputStream(bytes)));
  }

  @Test
  public void testLateOverrideEncodingPositionsDoesNotDivergeFromDirectCoder() throws Exception {
    JavaFieldSchema provider = new JavaFieldSchema();
    TypeDescriptor<SmallPojoV2> td = TypeDescriptor.of(SmallPojoV2.class);
    Schema freshSchema = SerializableUtils.clone(provider.schemaFor(td));
    freshSchema.setUUID(UUID.randomUUID());

    SchemaCoder<SmallPojoV2> directCoder =
        SchemaCoder.of(
            freshSchema,
            td,
            provider.new ToRowWithValueGetters<>(freshSchema, td),
            provider.fromRowFunction(td));
    assertTrue(directCoder.hasDirectCoder());

    // Materialize directCoder first with default positions (a=0, b=1, c=2).
    SmallPojoV2 item = new SmallPojoV2();
    item.a = 42;
    item.b = "sync";
    item.c = 999L;
    byte[] initialDirectBytes = encode(directCoder, item);

    // Register a late conflicting override after directCoder was already realized.
    SchemaCoder.overrideEncodingPositions(
        freshSchema.getUUID(), ImmutableMap.of("c", 0, "b", 1, "a", 2));

    // RowCoder.of(freshSchema), a freshly deserialized SchemaCoder, and directCoder's evolved
    // fallback path must all stay aligned with the originally committed encoding positions.
    RowCoder rowCoder = RowCoder.of(freshSchema);
    byte[] rowBytes = encode(rowCoder, directCoder.getToRowFunction().apply(item));
    assertArrayEquals(initialDirectBytes, rowBytes);

    SchemaCoder<SmallPojoV2> deserialized = SerializableUtils.clone(directCoder);
    assertTrue(deserialized.hasDirectCoder());
    assertArrayEquals(initialDirectBytes, encode(deserialized, item));
    SmallPojoV2 decoded = deserialized.decode(new ByteArrayInputStream(initialDirectBytes));
    assertEquals(item.a, decoded.a);
    assertEquals(item.b, decoded.b);
    assertEquals(item.c, decoded.c);

    // Trigger directCoder's evolved-stream fallback (stream has 2 fields instead of 3); fallback
    // RowCoder must decode using committed positions (a=0, b=1), not the late override.
    Schema twoFieldSchema =
        Schema.builder().addNullableInt32Field("a").addNullableStringField("b").build();
    byte[] twoFieldBytes =
        encode(
            RowCoder.of(twoFieldSchema),
            Row.withSchema(twoFieldSchema).addValues(77, "evolved").build());
    SmallPojoV2 evolvedDecoded = directCoder.decode(new ByteArrayInputStream(twoFieldBytes));
    assertEquals(Integer.valueOf(77), evolvedDecoded.a);
    assertEquals("evolved", evolvedDecoded.b);
    assertNull(evolvedDecoded.c);
  }

  /**
   * True no-scratch nullable POJO (<= 32 fields): none of Byte/Integer/Long/Boolean/Enum require a
   * decode scratch buffer, exercising DecodeImpl's !needsScratch && hasNullableFields path and
   * emitReadNullMaskWithPool (single-int mask).
   */
  @DefaultSchema(JavaFieldSchema.class)
  public static class AllNullableNoScratchPojo {
    public @Nullable Byte b;
    public @Nullable Integer i;
    public @Nullable Long l;
    public @Nullable Boolean z;
    public @Nullable Status status;

    public AllNullableNoScratchPojo() {}

    public AllNullableNoScratchPojo(
        @Nullable Byte b,
        @Nullable Integer i,
        @Nullable Long l,
        @Nullable Boolean z,
        @Nullable Status status) {
      this.b = b;
      this.i = i;
      this.l = l;
      this.z = z;
      this.status = status;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof AllNullableNoScratchPojo)) {
        return false;
      }
      AllNullableNoScratchPojo that = (AllNullableNoScratchPojo) o;
      return Objects.equals(b, that.b)
          && Objects.equals(i, that.i)
          && Objects.equals(l, that.l)
          && Objects.equals(z, that.z)
          && status == that.status;
    }

    @Override
    public int hashCode() {
      return Objects.hash(b, i, l, z, status);
    }
  }

  /** Boxed scratch-requiring primitives (Short, Float, Double). */
  @DefaultSchema(JavaFieldSchema.class)
  public static class BoxedScratchPrimitivesPojo {
    public @Nullable Short s;
    public @Nullable Float f;
    public @Nullable Double d;

    public BoxedScratchPrimitivesPojo() {}

    public BoxedScratchPrimitivesPojo(@Nullable Short s, @Nullable Float f, @Nullable Double d) {
      this.s = s;
      this.f = f;
      this.d = d;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof BoxedScratchPrimitivesPojo)) {
        return false;
      }
      BoxedScratchPrimitivesPojo that = (BoxedScratchPrimitivesPojo) o;
      return Objects.equals(s, that.s) && Objects.equals(f, that.f) && Objects.equals(d, that.d);
    }

    @Override
    public int hashCode() {
      return Objects.hash(s, f, d);
    }
  }

  /**
   * True no-scratch nullable POJO with > 32 fields (35 nullable ints), exercising DecodeImpl's
   * !needsScratch && hasNullableFields 64-bit mask path and emitReadNullMaskWithPool (> 32 fields).
   */
  @DefaultSchema(JavaFieldSchema.class)
  public static class WideNullableNoScratchPojo {
    public @Nullable Integer f00;
    public @Nullable Integer f01;
    public @Nullable Integer f02;
    public @Nullable Integer f03;
    public @Nullable Integer f04;
    public @Nullable Integer f05;
    public @Nullable Integer f06;
    public @Nullable Integer f07;
    public @Nullable Integer f08;
    public @Nullable Integer f09;
    public @Nullable Integer f10;
    public @Nullable Integer f11;
    public @Nullable Integer f12;
    public @Nullable Integer f13;
    public @Nullable Integer f14;
    public @Nullable Integer f15;
    public @Nullable Integer f16;
    public @Nullable Integer f17;
    public @Nullable Integer f18;
    public @Nullable Integer f19;
    public @Nullable Integer f20;
    public @Nullable Integer f21;
    public @Nullable Integer f22;
    public @Nullable Integer f23;
    public @Nullable Integer f24;
    public @Nullable Integer f25;
    public @Nullable Integer f26;
    public @Nullable Integer f27;
    public @Nullable Integer f28;
    public @Nullable Integer f29;
    public @Nullable Integer f30;
    public @Nullable Integer f31;
    public @Nullable Integer f32;
    public @Nullable Integer f33;
    public @Nullable Integer f34;

    public WideNullableNoScratchPojo() {}

    static WideNullableNoScratchPojo populated(boolean allNull, boolean sparseNulls) {
      WideNullableNoScratchPojo p = new WideNullableNoScratchPojo();
      if (allNull) {
        return p;
      }
      p.f00 = sparseNulls ? null : 0;
      p.f01 = 1;
      p.f02 = 2;
      p.f03 = 3;
      p.f04 = 4;
      p.f05 = 5;
      p.f06 = 6;
      p.f07 = 7;
      p.f08 = 8;
      p.f09 = 9;
      p.f10 = 10;
      p.f11 = 11;
      p.f12 = 12;
      p.f13 = 13;
      p.f14 = 14;
      p.f15 = sparseNulls ? null : 15;
      p.f16 = 16;
      p.f17 = 17;
      p.f18 = 18;
      p.f19 = 19;
      p.f20 = 20;
      p.f21 = 21;
      p.f22 = 22;
      p.f23 = 23;
      p.f24 = 24;
      p.f25 = 25;
      p.f26 = 26;
      p.f27 = 27;
      p.f28 = 28;
      p.f29 = 29;
      p.f30 = 30;
      p.f31 = 31;
      p.f32 = sparseNulls ? null : 32;
      p.f33 = 33;
      p.f34 = sparseNulls ? null : 34;
      return p;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof WideNullableNoScratchPojo)) {
        return false;
      }
      WideNullableNoScratchPojo that = (WideNullableNoScratchPojo) o;
      return Objects.equals(f00, that.f00)
          && Objects.equals(f01, that.f01)
          && Objects.equals(f02, that.f02)
          && Objects.equals(f03, that.f03)
          && Objects.equals(f04, that.f04)
          && Objects.equals(f05, that.f05)
          && Objects.equals(f06, that.f06)
          && Objects.equals(f07, that.f07)
          && Objects.equals(f08, that.f08)
          && Objects.equals(f09, that.f09)
          && Objects.equals(f10, that.f10)
          && Objects.equals(f11, that.f11)
          && Objects.equals(f12, that.f12)
          && Objects.equals(f13, that.f13)
          && Objects.equals(f14, that.f14)
          && Objects.equals(f15, that.f15)
          && Objects.equals(f16, that.f16)
          && Objects.equals(f17, that.f17)
          && Objects.equals(f18, that.f18)
          && Objects.equals(f19, that.f19)
          && Objects.equals(f20, that.f20)
          && Objects.equals(f21, that.f21)
          && Objects.equals(f22, that.f22)
          && Objects.equals(f23, that.f23)
          && Objects.equals(f24, that.f24)
          && Objects.equals(f25, that.f25)
          && Objects.equals(f26, that.f26)
          && Objects.equals(f27, that.f27)
          && Objects.equals(f28, that.f28)
          && Objects.equals(f29, that.f29)
          && Objects.equals(f30, that.f30)
          && Objects.equals(f31, that.f31)
          && Objects.equals(f32, that.f32)
          && Objects.equals(f33, that.f33)
          && Objects.equals(f34, that.f34);
    }

    @Override
    public int hashCode() {
      return Objects.hash(f00, f15, f32, f34);
    }
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class ConcreteArrayListPojo {
    public ArrayList<String> strings;
    public ArrayList<Integer> ints;
    public ArrayList<Long> longs;
    public ArrayList<Double> doubles;
    public ArrayList<NestedItem> items;

    public ConcreteArrayListPojo() {}

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof ConcreteArrayListPojo)) {
        return false;
      }
      ConcreteArrayListPojo that = (ConcreteArrayListPojo) o;
      return Objects.equals(strings, that.strings)
          && Objects.equals(ints, that.ints)
          && Objects.equals(longs, that.longs)
          && Objects.equals(doubles, that.doubles)
          && Objects.equals(items, that.items);
    }

    @Override
    public int hashCode() {
      return Objects.hash(strings, ints, longs, doubles, items);
    }
  }

  @Test
  public void testNullableNoScratchBoxedPrimitivesAndArrayListFields() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<AllNullableNoScratchPojo> noScratchCoder =
        registry.getSchemaCoder(AllNullableNoScratchPojo.class);
    assertTrue(noScratchCoder.hasDirectCoder());
    RowCoder noScratchRowCoder = RowCoder.of(noScratchCoder.getSchema());

    AllNullableNoScratchPojo[] cases =
        new AllNullableNoScratchPojo[] {
          new AllNullableNoScratchPojo((byte) -5, 12345, -99L, true, Status.ACTIVE),
          new AllNullableNoScratchPojo(null, null, null, null, null),
          new AllNullableNoScratchPojo((byte) 0, 7, null, false, Status.CLOSED),
        };
    for (AllNullableNoScratchPojo p : cases) {
      byte[] direct = encode(noScratchCoder, p);
      byte[] rowBytes = encode(noScratchRowCoder, noScratchCoder.getToRowFunction().apply(p));
      assertArrayEquals(rowBytes, direct);
      assertEquals(p, noScratchCoder.decode(new ByteArrayInputStream(direct)));
      assertEquals(direct.length, observeSize(noScratchCoder, p));
    }

    // > 32 fields true no-scratch nullable POJO (64-bit null mask via emitReadNullMaskWithPool).
    SchemaCoder<WideNullableNoScratchPojo> wideNoScratchCoder =
        registry.getSchemaCoder(WideNullableNoScratchPojo.class);
    assertTrue(wideNoScratchCoder.hasDirectCoder());
    RowCoder wideNoScratchRowCoder = RowCoder.of(wideNoScratchCoder.getSchema());
    WideNullableNoScratchPojo[] wideCases =
        new WideNullableNoScratchPojo[] {
          WideNullableNoScratchPojo.populated(false, false),
          WideNullableNoScratchPojo.populated(true, false),
          WideNullableNoScratchPojo.populated(false, true),
        };
    for (WideNullableNoScratchPojo p : wideCases) {
      byte[] direct = encode(wideNoScratchCoder, p);
      byte[] rowBytes =
          encode(wideNoScratchRowCoder, wideNoScratchCoder.getToRowFunction().apply(p));
      assertArrayEquals(rowBytes, direct);
      assertEquals(p, wideNoScratchCoder.decode(new ByteArrayInputStream(direct)));
      assertEquals(direct.length, observeSize(wideNoScratchCoder, p));
    }

    // Boxed scratch-requiring primitives (Short, Float, Double).
    SchemaCoder<BoxedScratchPrimitivesPojo> scratchBoxedCoder =
        registry.getSchemaCoder(BoxedScratchPrimitivesPojo.class);
    assertTrue(scratchBoxedCoder.hasDirectCoder());
    RowCoder scratchBoxedRowCoder = RowCoder.of(scratchBoxedCoder.getSchema());
    BoxedScratchPrimitivesPojo[] boxedCases =
        new BoxedScratchPrimitivesPojo[] {
          new BoxedScratchPrimitivesPojo((short) 320, 1.5f, -2.25),
          new BoxedScratchPrimitivesPojo(null, null, null),
          new BoxedScratchPrimitivesPojo((short) -12, null, 0.25),
        };
    for (BoxedScratchPrimitivesPojo p : boxedCases) {
      byte[] direct = encode(scratchBoxedCoder, p);
      byte[] rowBytes = encode(scratchBoxedRowCoder, scratchBoxedCoder.getToRowFunction().apply(p));
      assertArrayEquals(rowBytes, direct);
      assertEquals(p, scratchBoxedCoder.decode(new ByteArrayInputStream(direct)));
      assertEquals(direct.length, observeSize(scratchBoxedCoder, p));
    }

    SchemaCoder<ConcreteArrayListPojo> listCoder =
        registry.getSchemaCoder(ConcreteArrayListPojo.class);
    assertTrue(listCoder.hasDirectCoder());
    RowCoder listRowCoder = RowCoder.of(listCoder.getSchema());
    ConcreteArrayListPojo lp = new ConcreteArrayListPojo();
    lp.strings = new ArrayList<>(Arrays.asList("a", "bb"));
    lp.ints = new ArrayList<>(Arrays.asList(1, -2, 3));
    lp.longs = new ArrayList<>(Arrays.asList(10L, -20L));
    lp.doubles = new ArrayList<>(Arrays.asList(0.5, 1.25));
    lp.items = new ArrayList<>(Collections.singletonList(new NestedItem("n", 4, 8.0)));
    byte[] listDirect = encode(listCoder, lp);
    byte[] listRow = encode(listRowCoder, listCoder.getToRowFunction().apply(lp));
    assertArrayEquals(listRow, listDirect);
    ConcreteArrayListPojo decoded = listCoder.decode(new ByteArrayInputStream(listDirect));
    assertEquals(lp, decoded);
    assertEquals(ArrayList.class, decoded.strings.getClass());
    assertEquals(ArrayList.class, decoded.ints.getClass());
    assertEquals(ArrayList.class, decoded.longs.getClass());
    assertEquals(ArrayList.class, decoded.doubles.getClass());
    assertEquals(ArrayList.class, decoded.items.getClass());
    assertEquals(listDirect.length, observeSize(listCoder, lp));

    // Empty lists on ConcreteArrayListPojo.
    ConcreteArrayListPojo emptyLp = new ConcreteArrayListPojo();
    emptyLp.strings = new ArrayList<>();
    emptyLp.ints = new ArrayList<>();
    emptyLp.longs = new ArrayList<>();
    emptyLp.doubles = new ArrayList<>();
    emptyLp.items = new ArrayList<>();
    byte[] emptyDirect = encode(listCoder, emptyLp);
    byte[] emptyRow = encode(listRowCoder, listCoder.getToRowFunction().apply(emptyLp));
    assertArrayEquals(emptyRow, emptyDirect);
    ConcreteArrayListPojo emptyDecoded = listCoder.decode(new ByteArrayInputStream(emptyDirect));
    assertEquals(emptyLp, emptyDecoded);
    assertEquals(ArrayList.class, emptyDecoded.strings.getClass());
    assertEquals(ArrayList.class, emptyDecoded.ints.getClass());
    assertEquals(ArrayList.class, emptyDecoded.longs.getClass());
    assertEquals(ArrayList.class, emptyDecoded.doubles.getClass());
    assertEquals(ArrayList.class, emptyDecoded.items.getClass());

    // Chunked-iterable (size = -1) wire encoding decoded into ConcreteArrayListPojo fields.
    Schema listSchema = listCoder.getSchema();
    SchemaCoder<NestedItem> nestedItemCoder = registry.getSchemaCoder(NestedItem.class);
    ByteArrayOutputStream chunkedOut = new ByteArrayOutputStream();
    VarInt.encode(listSchema.getFieldCount(), chunkedOut);
    VarInt.encode(0, chunkedOut);
    for (Schema.Field field : listSchema.getFields()) {
      switch (field.getName()) {
        case "strings":
          IterableCoder.of(StringUtf8Coder.of()).encode(() -> lp.strings.iterator(), chunkedOut);
          break;
        case "ints":
          IterableCoder.of(VarIntCoder.of()).encode(() -> lp.ints.iterator(), chunkedOut);
          break;
        case "longs":
          IterableCoder.of(VarLongCoder.of()).encode(() -> lp.longs.iterator(), chunkedOut);
          break;
        case "doubles":
          IterableCoder.of(DoubleCoder.of()).encode(() -> lp.doubles.iterator(), chunkedOut);
          break;
        case "items":
          IterableCoder.of(nestedItemCoder).encode(() -> lp.items.iterator(), chunkedOut);
          break;
        default:
          throw new AssertionError("Unexpected field: " + field.getName());
      }
    }
    ConcreteArrayListPojo chunkedDecoded =
        listCoder.decode(new ByteArrayInputStream(chunkedOut.toByteArray()));
    assertEquals(lp, chunkedDecoded);
    assertEquals(ArrayList.class, chunkedDecoded.strings.getClass());
    assertEquals(ArrayList.class, chunkedDecoded.ints.getClass());
    assertEquals(ArrayList.class, chunkedDecoded.longs.getClass());
    assertEquals(ArrayList.class, chunkedDecoded.doubles.getClass());
    assertEquals(ArrayList.class, chunkedDecoded.items.getClass());
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class EnumOnlyPojo {
    public Status status;

    public EnumOnlyPojo() {}

    public EnumOnlyPojo(Status status) {
      this.status = status;
    }
  }

  @Test
  public void testWrapperCodersVerifyDeterministicNullBitmapAndCorruptEnumDecode()
      throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<NestedItem> itemCoder = registry.getSchemaCoder(NestedItem.class);
    assertTrue(itemCoder.hasDirectCoder());
    JavaFieldSchema provider = new JavaFieldSchema();
    // verifyDeterministic succeeds for deterministic schemas and throws NonDeterministicException
    // for schemas containing DOUBLE, on both SchemaCoder and underlying DirectSchemaCoderBase.
    SchemaCoder<SmallPojoV2> detCoder = registry.getSchemaCoder(SmallPojoV2.class);
    assertTrue(detCoder.hasDirectCoder());
    detCoder.verifyDeterministic();
    TypeDescriptor<SmallPojoV2> detTd = TypeDescriptor.of(SmallPojoV2.class);
    Coder<SmallPojoV2> detDirectBase =
        DirectSchemaCoderGenerator.tryGenerate(
            detCoder.getSchema(),
            detTd,
            provider.new ToRowWithValueGetters<>(detCoder.getSchema(), detTd),
            provider.fromRowFunction(detTd));
    assertNotNull(detDirectBase);
    detDirectBase.verifyDeterministic();

    assertThrows(Coder.NonDeterministicException.class, itemCoder::verifyDeterministic);
    TypeDescriptor<NestedItem> itemTd = TypeDescriptor.of(NestedItem.class);
    Coder<NestedItem> nonDetDirectBase =
        DirectSchemaCoderGenerator.tryGenerate(
            itemCoder.getSchema(),
            itemTd,
            provider.new ToRowWithValueGetters<>(itemCoder.getSchema(), itemTd),
            provider.fromRowFunction(itemTd));
    assertNotNull(nonDetDirectBase);
    assertThrows(Coder.NonDeterministicException.class, nonDetDirectBase::verifyDeterministic);

    // Wrapper coders: KvCoder, NullableCoder, ListCoder.
    KvCoder<String, NestedItem> kvCoder = KvCoder.of(StringUtf8Coder.of(), itemCoder);
    KV<String, NestedItem> kv = KV.of("k1", new NestedItem("v", 3, 1.5));
    assertEquals(kv, kvCoder.decode(new ByteArrayInputStream(encode(kvCoder, kv))));

    NullableCoder<NestedItem> nullableCoder = NullableCoder.of(itemCoder);
    assertNull(nullableCoder.decode(new ByteArrayInputStream(encode(nullableCoder, null))));
    NestedItem item = new NestedItem("nonnull", 1, 2.0);
    assertEquals(item, nullableCoder.decode(new ByteArrayInputStream(encode(nullableCoder, item))));

    ListCoder<NestedItem> listCoder = ListCoder.of(itemCoder);
    List<NestedItem> items = Arrays.asList(item, new NestedItem("two", 2, 4.0));
    assertEquals(items, listCoder.decode(new ByteArrayInputStream(encode(listCoder, items))));

    // Non-nullable schema receiving a wire stream with nullByteLen > 0 (evolved nullable writer
    // with all non-null values) must fall back via decodeEvolvedAfterNullLen cleanly.
    Schema nullableItemSchema =
        Schema.builder()
            .addNullableStringField("label")
            .addNullableInt32Field("qty")
            .addNullableDoubleField("price")
            .build();
    byte[] nullableWriterBytes =
        encode(
            RowCoder.of(nullableItemSchema),
            Row.withSchema(nullableItemSchema).addValues("fromNullable", 11, 6.25).build());
    // All-non-null values encode nullByteLen=0, so craft a stream with an explicit trailing 0x00
    // bitmap byte (fieldCount=3, nullByteLen=1, bitmap=0x00, payload) to force the fallback path.
    ByteArrayOutputStream explicitNullByteOut = new ByteArrayOutputStream();
    VarInt.encode(3, explicitNullByteOut);
    VarInt.encode(1, explicitNullByteOut);
    explicitNullByteOut.write(0x00);
    StringUtf8Coder.of().encode("fromNullBitmap", explicitNullByteOut);
    VarInt.encode(11, explicitNullByteOut);
    DoubleCoder.of().encode(6.25, explicitNullByteOut);
    NestedItem decodedFromNullBitmap =
        itemCoder.decode(new ByteArrayInputStream(explicitNullByteOut.toByteArray()));
    assertEquals(new NestedItem("fromNullBitmap", 11, 6.25), decodedFromNullBitmap);
    assertEquals(
        new NestedItem("fromNullable", 11, 6.25),
        itemCoder.decode(new ByteArrayInputStream(nullableWriterBytes)));

    // Corrupt out-of-range enum ordinal in wire stream throws CoderException from decode().
    SchemaCoder<EnumOnlyPojo> enumCoder = registry.getSchemaCoder(EnumOnlyPojo.class);
    assertTrue(enumCoder.hasDirectCoder());
    ByteArrayOutputStream corruptEnum = new ByteArrayOutputStream();
    VarInt.encode(1, corruptEnum); // fieldCount = 1
    VarInt.encode(0, corruptEnum); // nullByteLen = 0
    VarInt.encode(99, corruptEnum); // out-of-range enum ordinal
    assertThrows(
        CoderException.class,
        () -> enumCoder.decode(new ByteArrayInputStream(corruptEnum.toByteArray())));
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class CyclicNodePojo {
    public String name;
    public @Nullable CyclicNodePojo next;

    public CyclicNodePojo() {}

    public CyclicNodePojo(String name, @Nullable CyclicNodePojo next) {
      this.name = name;
      this.next = next;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof CyclicNodePojo)) {
        return false;
      }
      CyclicNodePojo that = (CyclicNodePojo) o;
      return Objects.equals(name, that.name) && Objects.equals(next, that.next);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name, next);
    }
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class NestedEvolutionHolder {
    public SmallPojoV2 child;
    public List<SmallPojoV2> children;

    public NestedEvolutionHolder() {}
  }

  @DefaultSchema(JavaBeanSchema.class)
  public static class WideReturnSetterBean {
    private long l;
    private double d;
    private String s;

    public WideReturnSetterBean() {}

    public long getL() {
      return l;
    }

    public long setL(long l) {
      this.l = l;
      return l;
    }

    public double getD() {
      return d;
    }

    public double setD(double d) {
      this.d = d;
      return d;
    }

    public String getS() {
      return s;
    }

    public WideReturnSetterBean setS(String s) {
      this.s = s;
      return this;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof WideReturnSetterBean)) {
        return false;
      }
      WideReturnSetterBean that = (WideReturnSetterBean) o;
      return l == that.l && Double.compare(d, that.d) == 0 && Objects.equals(s, that.s);
    }

    @Override
    public int hashCode() {
      return Objects.hash(l, d, s);
    }
  }

  @Test
  public void testNestedEvolutionCyclicFallbackAndWideReturnSetters() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();

    // 1. Self-referencing POJO with an explicit finite-depth Schema hits DirectSchemaCoderGenerator
    //    visited-set guard and falls back gracefully.
    Schema leafSchema = Schema.builder().addStringField("name").build();
    Schema parentSchema =
        Schema.builder().addStringField("name").addNullableRowField("next", leafSchema).build();
    JavaFieldSchema provider = new JavaFieldSchema();
    TypeDescriptor<CyclicNodePojo> cyclicTd = TypeDescriptor.of(CyclicNodePojo.class);
    SchemaCoder<CyclicNodePojo> cyclicCoder =
        SchemaCoder.of(
            parentSchema,
            cyclicTd,
            provider.new ToRowWithValueGetters<>(parentSchema, cyclicTd),
            provider.fromRowFunction(cyclicTd));
    assertFalse("Cyclic POJO must fall back from direct coder", cyclicCoder.hasDirectCoder());
    CyclicNodePojo head = new CyclicNodePojo("head", null);
    byte[] cyclicBytes = encode(cyclicCoder, head);
    assertEquals(head, cyclicCoder.decode(new ByteArrayInputStream(cyclicBytes)));

    // 2. Nested SUB_ROW and LIST_ROW schema evolution exercises nested actualFromRow fallback.
    SchemaCoder<NestedEvolutionHolder> holderCoder =
        registry.getSchemaCoder(NestedEvolutionHolder.class);
    assertTrue(holderCoder.hasDirectCoder());
    Schema oldChildSchema =
        Schema.builder().addNullableInt32Field("a").addNullableStringField("b").build();
    Schema oldHolderSchema =
        Schema.builder()
            .addRowField("child", oldChildSchema)
            .addArrayField("children", FieldType.row(oldChildSchema))
            .build();
    Row oldChild1 = Row.withSchema(oldChildSchema).addValues(10, "c1").build();
    Row oldChild2 = Row.withSchema(oldChildSchema).addValues(20, "c2").build();
    Row oldHolderRow =
        Row.withSchema(oldHolderSchema)
            .addValues(oldChild1, Collections.singletonList(oldChild2))
            .build();
    byte[] evolvedNestedBytes = encode(RowCoder.of(oldHolderSchema), oldHolderRow);
    NestedEvolutionHolder decodedHolder =
        holderCoder.decode(new ByteArrayInputStream(evolvedNestedBytes));
    assertEquals(Integer.valueOf(10), decodedHolder.child.a);
    assertEquals("c1", decodedHolder.child.b);
    assertNull(decodedHolder.child.c);
    assertEquals(1, decodedHolder.children.size());
    assertEquals(Integer.valueOf(20), decodedHolder.children.get(0).a);
    assertEquals("c2", decodedHolder.children.get(0).b);
    assertNull(decodedHolder.children.get(0).c);

    // 3. JavaBean setters returning long (POP2), double (POP2), and this (POP).
    SchemaCoder<WideReturnSetterBean> beanCoder =
        registry.getSchemaCoder(WideReturnSetterBean.class);
    assertTrue(beanCoder.hasDirectCoder());
    WideReturnSetterBean bean = new WideReturnSetterBean();
    bean.setL(1234567890123L);
    bean.setD(-42.75);
    bean.setS("fluent");
    byte[] beanBytes = encode(beanCoder, bean);
    byte[] beanRowBytes =
        encode(RowCoder.of(beanCoder.getSchema()), beanCoder.getToRowFunction().apply(bean));
    assertArrayEquals(beanRowBytes, beanBytes);
    assertEquals(bean, beanCoder.decode(new ByteArrayInputStream(beanBytes)));
    assertEquals(beanBytes.length, observeSize(beanCoder, bean));
  }

  public static class MismatchedGenericBean {
    private List<String> tags = new ArrayList<>();

    public MismatchedGenericBean() {}

    public List<String> getTags() {
      return tags;
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    public void setTags(List<Integer> tags) {
      this.tags = (List) tags;
    }
  }

  public static class MismatchedNullableBean {
    private @Nullable String val;

    public MismatchedNullableBean() {}

    public @Nullable String getVal() {
      return val;
    }

    public void setVal(String val) {
      this.val = val;
    }
  }

  public static class OuterWithUnsupportedTailPojo {
    public NestedItem child;
    public java.time.Instant ts;

    public OuterWithUnsupportedTailPojo() {}
  }

  @Test
  public void testFailedOuterFallbackDoesNotCommitChildAndBeanGenericMismatchFallsBack()
      throws Exception {
    // 1. JavaBean with mismatched generic setter type or mismatched nullability must fall back.
    JavaBeanSchema beanProvider = new JavaBeanSchema();
    Schema genericBeanSchema = Schema.builder().addArrayField("tags", FieldType.STRING).build();
    TypeDescriptor<MismatchedGenericBean> genericTd =
        TypeDescriptor.of(MismatchedGenericBean.class);
    SchemaCoder<MismatchedGenericBean> genericCoder =
        SchemaCoder.of(
            genericBeanSchema,
            genericTd,
            beanProvider.new ToRowWithValueGetters<>(genericBeanSchema, genericTd),
            beanProvider.fromRowFunction(genericTd));
    assertFalse(
        "JavaBean with mismatched generic setter parameter must fall back",
        genericCoder.hasDirectCoder());

    Schema nullableBeanSchema = Schema.builder().addNullableStringField("val").build();
    TypeDescriptor<MismatchedNullableBean> nullableTd =
        TypeDescriptor.of(MismatchedNullableBean.class);
    SchemaCoder<MismatchedNullableBean> nullableCoder =
        SchemaCoder.of(
            nullableBeanSchema,
            nullableTd,
            beanProvider.new ToRowWithValueGetters<>(nullableBeanSchema, nullableTd),
            beanProvider.fromRowFunction(nullableTd));
    assertFalse(
        "JavaBean with mismatched setter nullability must fall back",
        nullableCoder.hasDirectCoder());

    // 2. When outer direct coder generation fails after inspecting an eligible nested child POJO,
    //    the child schema UUID must NOT be speculatively committed into REALIZED_DIRECT_CODERS.
    JavaFieldSchema pojoProvider = new JavaFieldSchema();
    TypeDescriptor<NestedItem> childTd = TypeDescriptor.of(NestedItem.class);
    Schema childSchema = SerializableUtils.clone(pojoProvider.schemaFor(childTd));
    UUID childUuid = UUID.randomUUID();
    childSchema.setUUID(childUuid);
    Schema outerSchema =
        Schema.builder()
            .addRowField("child", childSchema)
            .addLogicalTypeField("ts", new MicrosInstant())
            .build();
    TypeDescriptor<OuterWithUnsupportedTailPojo> outerTd =
        TypeDescriptor.of(OuterWithUnsupportedTailPojo.class);
    SchemaCoder<OuterWithUnsupportedTailPojo> outerCoder =
        SchemaCoder.of(
            outerSchema,
            outerTd,
            pojoProvider.new ToRowWithValueGetters<>(outerSchema, outerTd),
            pojoProvider.fromRowFunction(outerTd));
    assertFalse(
        "Outer POJO with unsupported MicrosInstant tail field must fall back",
        outerCoder.hasDirectCoder());

    // Register a reordered override on childUuid after outer fallback; it must take effect cleanly.
    SchemaCoder.overrideEncodingPositions(
        childUuid, ImmutableMap.of("price", 0, "qty", 1, "label", 2));
    SchemaCoder<NestedItem> childDirectCoder =
        SchemaCoder.of(
            childSchema,
            childTd,
            pojoProvider.new ToRowWithValueGetters<>(childSchema, childTd),
            pojoProvider.fromRowFunction(childTd));
    assertTrue(childDirectCoder.hasDirectCoder());

    NestedItem item = new NestedItem("reordered", 7, 3.25);
    byte[] directChildBytes = encode(childDirectCoder, item);
    byte[] rowChildBytes =
        encode(RowCoder.of(childSchema), childDirectCoder.getToRowFunction().apply(item));
    assertArrayEquals(rowChildBytes, directChildBytes);

    // Confirm the wire order actually reflects the override (price, qty, label) rather than
    // default (label, qty, price).
    ByteArrayOutputStream expectedReordered = new ByteArrayOutputStream();
    VarInt.encode(3, expectedReordered);
    VarInt.encode(0, expectedReordered);
    DoubleCoder.of().encode(3.25, expectedReordered);
    VarInt.encode(7, expectedReordered);
    StringUtf8Coder.of().encode("reordered", expectedReordered);
    assertArrayEquals(expectedReordered.toByteArray(), directChildBytes);
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class TwoNestedItemsPojo {
    public NestedItem first;
    public NestedItem second;

    public TwoNestedItemsPojo() {}

    public TwoNestedItemsPojo(NestedItem first, NestedItem second) {
      this.first = first;
      this.second = second;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof TwoNestedItemsPojo)) {
        return false;
      }
      TwoNestedItemsPojo that = (TwoNestedItemsPojo) o;
      return Objects.equals(first, that.first) && Objects.equals(second, that.second);
    }

    @Override
    public int hashCode() {
      return Objects.hash(first, second);
    }
  }

  private static class HiddenFluentToken {}

  @DefaultSchema(JavaBeanSchema.class)
  public static class HiddenFluentSetterReturnBean {
    private String name;

    public HiddenFluentSetterReturnBean() {}

    public String getName() {
      return name;
    }

    public HiddenFluentToken setName(String name) {
      this.name = name;
      return new HiddenFluentToken();
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof HiddenFluentSetterReturnBean)) {
        return false;
      }
      return Objects.equals(name, ((HiddenFluentSetterReturnBean) o).name);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name);
    }
  }

  @Test
  public void testConflictingSameUuidInBatchTerminatesAndInaccessibleSetterReturnFallsBack()
      throws Exception {
    // 1. Two nested schemas in the same direct-coder tree sharing a UUID with conflicting
    //    encodingPositions must terminate promptly (bounded retries) and fall back cleanly.
    JavaFieldSchema pojoProvider = new JavaFieldSchema();
    TypeDescriptor<NestedItem> itemTd = TypeDescriptor.of(NestedItem.class);
    UUID conflictingUuid = UUID.randomUUID();

    Schema childA = SerializableUtils.clone(pojoProvider.schemaFor(itemTd));
    childA.setUUID(conflictingUuid);
    childA.setEncodingPositions(ImmutableMap.of("label", 0, "qty", 1, "price", 2));

    Schema childB = SerializableUtils.clone(pojoProvider.schemaFor(itemTd));
    childB.setUUID(conflictingUuid);
    childB.setEncodingPositions(ImmutableMap.of("price", 0, "qty", 1, "label", 2));

    Schema outerSchema =
        Schema.builder().addRowField("first", childA).addRowField("second", childB).build();
    outerSchema.setUUID(UUID.randomUUID());

    TypeDescriptor<TwoNestedItemsPojo> outerTd = TypeDescriptor.of(TwoNestedItemsPojo.class);
    Coder<TwoNestedItemsPojo> direct =
        DirectSchemaCoderGenerator.tryGenerate(
            outerSchema,
            outerTd,
            pojoProvider.new ToRowWithValueGetters<>(outerSchema, outerTd),
            pojoProvider.fromRowFunction(outerTd));
    assertNull("Conflicting same-UUID nested schemas must fall back instead of looping", direct);

    // 2. JavaBean whose fluent setter returns a private inaccessible class must fall back cleanly
    //    before ByteBuddy codegen.
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<HiddenFluentSetterReturnBean> beanCoder =
        registry.getSchemaCoder(HiddenFluentSetterReturnBean.class);
    assertFalse(
        "Fluent setter with inaccessible return type must fall back", beanCoder.hasDirectCoder());
    HiddenFluentSetterReturnBean bean = new HiddenFluentSetterReturnBean();
    bean.setName("hello");
    assertEquals(bean, beanCoder.decode(new ByteArrayInputStream(encode(beanCoder, bean))));
  }

  /**
   * 140-field POJO exercising both chunked DirectSchemaCoder (>64) and chunked POJOUtils (>128).
   */
  @DefaultSchema(JavaFieldSchema.class)
  public static class Wide140Pojo {
    public int i00, i01, i02, i03, i04, i05, i06, i07, i08, i09;
    public int i10, i11, i12, i13, i14, i15, i16, i17, i18, i19;
    public int i20, i21, i22, i23, i24, i25, i26, i27, i28, i29;
    public int i30, i31, i32, i33, i34;
    public long l00, l01, l02, l03, l04, l05, l06, l07, l08, l09;
    public long l10, l11, l12, l13, l14, l15, l16, l17, l18, l19;
    public long l20, l21, l22, l23, l24, l25, l26, l27, l28, l29;
    public long l30, l31, l32, l33, l34;
    public double d00, d01, d02, d03, d04, d05, d06, d07, d08, d09;
    public double d10, d11, d12, d13, d14, d15, d16, d17, d18, d19;
    public double d20, d21, d22, d23, d24, d25, d26, d27, d28, d29;
    public double d30, d31, d32, d33, d34;
    public @Nullable String s00, s01, s02, s03, s04, s05, s06, s07, s08, s09;
    public @Nullable String s10, s11, s12, s13, s14, s15, s16, s17, s18, s19;
    public @Nullable String s20, s21, s22, s23, s24, s25, s26, s27, s28, s29;
    public @Nullable String s30, s31, s32, s33, s34;

    public Wide140Pojo() {
      // Non-null default to verify chunked decode explicitly overwrites defaulted fields with null.
      this.s01 = "default-non-null";
      this.s34 = "default-tail";
    }

    static Wide140Pojo sample(boolean sparseNulls) {
      Wide140Pojo p = new Wide140Pojo();
      p.i00 = 1;
      p.i17 = 17;
      p.i34 = 34;
      p.l00 = 100L;
      p.l17 = 1700L;
      p.l34 = 3400L;
      p.d00 = 0.5;
      p.d17 = 17.5;
      p.d34 = 34.5;
      p.s00 = "first";
      p.s01 = sparseNulls ? null : "second";
      p.s02 = "s02";
      p.s03 = "s03";
      p.s04 = "s04";
      p.s05 = "s05";
      p.s06 = "s06";
      p.s07 = "s07";
      p.s08 = "s08";
      p.s09 = "s09";
      p.s10 = "s10";
      p.s11 = "s11";
      p.s12 = "s12";
      p.s13 = "s13";
      p.s14 = "s14";
      p.s15 = "s15";
      p.s16 = "s16";
      p.s17 = "mid-café";
      p.s18 = "s18";
      p.s19 = "s19";
      p.s20 = sparseNulls ? null : "twenty";
      p.s21 = "s21";
      p.s22 = "s22";
      p.s23 = "s23";
      p.s24 = "s24";
      p.s25 = "s25";
      p.s26 = "s26";
      p.s27 = "s27";
      p.s28 = "s28";
      p.s29 = "s29";
      p.s30 = "s30";
      p.s31 = "s31";
      p.s32 = "s32";
      p.s33 = "thirty-three";
      p.s34 = sparseNulls ? null : "last";
      return p;
    }
  }

  @Test
  public void testChunkedDirectSchemaCoderAndChunkedPojoCreator140Fields() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<Wide140Pojo> coder = registry.getSchemaCoder(Wide140Pojo.class);
    assertEquals(140, coder.getSchema().getFieldCount());
    assertTrue("Expected chunked DirectSchemaCoder for Wide140Pojo", coder.hasDirectCoder());

    RowCoder rowCoder = RowCoder.of(coder.getSchema());
    for (boolean sparseNulls : new boolean[] {false, true}) {
      Wide140Pojo sample = Wide140Pojo.sample(sparseNulls);
      byte[] directBytes = encode(coder, sample);
      ByteArrayInputStream headerIn = new ByteArrayInputStream(directBytes);
      assertEquals(140, VarInt.decodeInt(headerIn));
      // sample(false) must genuinely hit nullByteLen == 0; sample(true) nulls s34 (pos 139 -> 18B).
      assertEquals(sparseNulls ? 18 : 0, VarInt.decodeInt(headerIn));

      Row asRow = coder.getToRowFunction().apply(sample);
      byte[] rowBytes = encode(rowCoder, asRow);
      assertArrayEquals(rowBytes, directBytes);

      assertFalse(coder.isRegisterByteSizeObserverCheap(sample));
      assertEquals(directBytes.length, observeSize(coder, sample));

      Wide140Pojo decodedDirect = coder.decode(new ByteArrayInputStream(directBytes));
      assertEquals(asRow, coder.getToRowFunction().apply(decodedDirect));

      // Also exercise chunked POJOUtils.SetFieldCreateInstruction (>128 fields) via
      // fromRowFunction.
      Row decodedRow = rowCoder.decode(new ByteArrayInputStream(rowBytes));
      Wide140Pojo fromRow = coder.getFromRowFunction().apply(decodedRow);
      assertEquals(asRow, coder.getToRowFunction().apply(fromRow));
    }
  }

  /**
   * 68-field JavaBean exercising chunked DirectSchemaCoder (>64 fields, 3 chunks) with nullable
   * getters, non-null constructor defaults, fluent setters, and single-evaluation getter tracking.
   */
  @DefaultSchema(JavaBeanSchema.class)
  public static class Wide68Bean {
    private final int[] iv = new int[34];
    private final @Nullable String[] sv = new String[34];
    final transient int[] strGetterCounts = new int[34];

    public Wide68Bean() {
      sv[1] = "default-s01";
      sv[33] = "default-s33";
    }

    private @Nullable String readStr(int idx) {
      strGetterCounts[idx]++;
      return sv[idx];
    }

    void resetGetterCounts() {
      Arrays.fill(strGetterCounts, 0);
    }

    static void populate(Wide68Bean b, String prefix, boolean sparseNulls) {
      for (int i = 0; i < 34; i++) {
        b.iv[i] = 100 + i;
        b.sv[i] = (sparseNulls && (i == 1 || i == 17 || i == 33)) ? null : (prefix + i);
      }
    }

    static Wide68Bean sample(boolean sparseNulls) {
      Wide68Bean b = new Wide68Bean();
      populate(b, "str-", sparseNulls);
      return b;
    }

    public int getI00() {
      return iv[0];
    }

    public void setI00(int v) {
      iv[0] = v;
    }

    public int getI01() {
      return iv[1];
    }

    public void setI01(int v) {
      iv[1] = v;
    }

    public int getI02() {
      return iv[2];
    }

    public void setI02(int v) {
      iv[2] = v;
    }

    public int getI03() {
      return iv[3];
    }

    public void setI03(int v) {
      iv[3] = v;
    }

    public int getI04() {
      return iv[4];
    }

    public void setI04(int v) {
      iv[4] = v;
    }

    public int getI05() {
      return iv[5];
    }

    public void setI05(int v) {
      iv[5] = v;
    }

    public int getI06() {
      return iv[6];
    }

    public void setI06(int v) {
      iv[6] = v;
    }

    public int getI07() {
      return iv[7];
    }

    public void setI07(int v) {
      iv[7] = v;
    }

    public int getI08() {
      return iv[8];
    }

    public void setI08(int v) {
      iv[8] = v;
    }

    public int getI09() {
      return iv[9];
    }

    public void setI09(int v) {
      iv[9] = v;
    }

    public int getI10() {
      return iv[10];
    }

    public void setI10(int v) {
      iv[10] = v;
    }

    public int getI11() {
      return iv[11];
    }

    public void setI11(int v) {
      iv[11] = v;
    }

    public int getI12() {
      return iv[12];
    }

    public void setI12(int v) {
      iv[12] = v;
    }

    public int getI13() {
      return iv[13];
    }

    public void setI13(int v) {
      iv[13] = v;
    }

    public int getI14() {
      return iv[14];
    }

    public void setI14(int v) {
      iv[14] = v;
    }

    public int getI15() {
      return iv[15];
    }

    public void setI15(int v) {
      iv[15] = v;
    }

    public int getI16() {
      return iv[16];
    }

    public void setI16(int v) {
      iv[16] = v;
    }

    public int getI17() {
      return iv[17];
    }

    public void setI17(int v) {
      iv[17] = v;
    }

    public int getI18() {
      return iv[18];
    }

    public void setI18(int v) {
      iv[18] = v;
    }

    public int getI19() {
      return iv[19];
    }

    public void setI19(int v) {
      iv[19] = v;
    }

    public int getI20() {
      return iv[20];
    }

    public void setI20(int v) {
      iv[20] = v;
    }

    public int getI21() {
      return iv[21];
    }

    public void setI21(int v) {
      iv[21] = v;
    }

    public int getI22() {
      return iv[22];
    }

    public void setI22(int v) {
      iv[22] = v;
    }

    public int getI23() {
      return iv[23];
    }

    public void setI23(int v) {
      iv[23] = v;
    }

    public int getI24() {
      return iv[24];
    }

    public void setI24(int v) {
      iv[24] = v;
    }

    public int getI25() {
      return iv[25];
    }

    public void setI25(int v) {
      iv[25] = v;
    }

    public int getI26() {
      return iv[26];
    }

    public void setI26(int v) {
      iv[26] = v;
    }

    public int getI27() {
      return iv[27];
    }

    public void setI27(int v) {
      iv[27] = v;
    }

    public int getI28() {
      return iv[28];
    }

    public void setI28(int v) {
      iv[28] = v;
    }

    public int getI29() {
      return iv[29];
    }

    public void setI29(int v) {
      iv[29] = v;
    }

    public int getI30() {
      return iv[30];
    }

    public void setI30(int v) {
      iv[30] = v;
    }

    public int getI31() {
      return iv[31];
    }

    public void setI31(int v) {
      iv[31] = v;
    }

    public int getI32() {
      return iv[32];
    }

    public void setI32(int v) {
      iv[32] = v;
    }

    public int getI33() {
      return iv[33];
    }

    public void setI33(int v) {
      iv[33] = v;
    }

    @SuppressWarnings("nullness")
    public String getS00() {
      return readStr(0);
    }

    public void setS00(String v) {
      sv[0] = v;
    }

    void clearRequiredS00ForTest() {
      sv[0] = null;
    }

    public @Nullable String getS01() {
      return readStr(1);
    }

    public Wide68Bean setS01(@Nullable String v) {
      sv[1] = v;
      return this;
    }

    public @Nullable String getS02() {
      return readStr(2);
    }

    public void setS02(@Nullable String v) {
      sv[2] = v;
    }

    public @Nullable String getS03() {
      return readStr(3);
    }

    public void setS03(@Nullable String v) {
      sv[3] = v;
    }

    public @Nullable String getS04() {
      return readStr(4);
    }

    public void setS04(@Nullable String v) {
      sv[4] = v;
    }

    public @Nullable String getS05() {
      return readStr(5);
    }

    public void setS05(@Nullable String v) {
      sv[5] = v;
    }

    public @Nullable String getS06() {
      return readStr(6);
    }

    public void setS06(@Nullable String v) {
      sv[6] = v;
    }

    public @Nullable String getS07() {
      return readStr(7);
    }

    public void setS07(@Nullable String v) {
      sv[7] = v;
    }

    public @Nullable String getS08() {
      return readStr(8);
    }

    public void setS08(@Nullable String v) {
      sv[8] = v;
    }

    public @Nullable String getS09() {
      return readStr(9);
    }

    public void setS09(@Nullable String v) {
      sv[9] = v;
    }

    public @Nullable String getS10() {
      return readStr(10);
    }

    public void setS10(@Nullable String v) {
      sv[10] = v;
    }

    public @Nullable String getS11() {
      return readStr(11);
    }

    public void setS11(@Nullable String v) {
      sv[11] = v;
    }

    public @Nullable String getS12() {
      return readStr(12);
    }

    public void setS12(@Nullable String v) {
      sv[12] = v;
    }

    public @Nullable String getS13() {
      return readStr(13);
    }

    public void setS13(@Nullable String v) {
      sv[13] = v;
    }

    public @Nullable String getS14() {
      return readStr(14);
    }

    public void setS14(@Nullable String v) {
      sv[14] = v;
    }

    public @Nullable String getS15() {
      return readStr(15);
    }

    public void setS15(@Nullable String v) {
      sv[15] = v;
    }

    public @Nullable String getS16() {
      return readStr(16);
    }

    public void setS16(@Nullable String v) {
      sv[16] = v;
    }

    public @Nullable String getS17() {
      return readStr(17);
    }

    public void setS17(@Nullable String v) {
      sv[17] = v;
    }

    public @Nullable String getS18() {
      return readStr(18);
    }

    public void setS18(@Nullable String v) {
      sv[18] = v;
    }

    public @Nullable String getS19() {
      return readStr(19);
    }

    public void setS19(@Nullable String v) {
      sv[19] = v;
    }

    public @Nullable String getS20() {
      return readStr(20);
    }

    public void setS20(@Nullable String v) {
      sv[20] = v;
    }

    public @Nullable String getS21() {
      return readStr(21);
    }

    public void setS21(@Nullable String v) {
      sv[21] = v;
    }

    public @Nullable String getS22() {
      return readStr(22);
    }

    public void setS22(@Nullable String v) {
      sv[22] = v;
    }

    public @Nullable String getS23() {
      return readStr(23);
    }

    public void setS23(@Nullable String v) {
      sv[23] = v;
    }

    public @Nullable String getS24() {
      return readStr(24);
    }

    public void setS24(@Nullable String v) {
      sv[24] = v;
    }

    public @Nullable String getS25() {
      return readStr(25);
    }

    public void setS25(@Nullable String v) {
      sv[25] = v;
    }

    public @Nullable String getS26() {
      return readStr(26);
    }

    public void setS26(@Nullable String v) {
      sv[26] = v;
    }

    public @Nullable String getS27() {
      return readStr(27);
    }

    public void setS27(@Nullable String v) {
      sv[27] = v;
    }

    public @Nullable String getS28() {
      return readStr(28);
    }

    public void setS28(@Nullable String v) {
      sv[28] = v;
    }

    public @Nullable String getS29() {
      return readStr(29);
    }

    public void setS29(@Nullable String v) {
      sv[29] = v;
    }

    public @Nullable String getS30() {
      return readStr(30);
    }

    public void setS30(@Nullable String v) {
      sv[30] = v;
    }

    public @Nullable String getS31() {
      return readStr(31);
    }

    public void setS31(@Nullable String v) {
      sv[31] = v;
    }

    public @Nullable String getS32() {
      return readStr(32);
    }

    public void setS32(@Nullable String v) {
      sv[32] = v;
    }

    public @Nullable String getS33() {
      return readStr(33);
    }

    public Wide68Bean setS33(@Nullable String v) {
      sv[33] = v;
      return this;
    }
  }

  @Test
  public void testChunkedDirectSchemaCoderWideJavaBeanEvaluateOnce() throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<Wide68Bean> coder = registry.getSchemaCoder(Wide68Bean.class);
    assertEquals(68, coder.getSchema().getFieldCount());
    assertTrue("Expected chunked DirectSchemaCoder for Wide68Bean", coder.hasDirectCoder());

    RowCoder rowCoder = RowCoder.of(coder.getSchema());
    for (boolean sparseNulls : new boolean[] {false, true}) {
      Wide68Bean sample = Wide68Bean.sample(sparseNulls);
      sample.resetGetterCounts();
      byte[] directBytes = encode(coder, sample);
      for (int i = 0; i < 34; i++) {
        assertEquals(
            "Nullable getter s" + i + " must be evaluated exactly once during chunked encode",
            1,
            sample.strGetterCounts[i]);
      }

      Row asRow = coder.getToRowFunction().apply(sample);
      byte[] rowBytes = encode(rowCoder, asRow);
      assertArrayEquals(rowBytes, directBytes);

      assertFalse(coder.isRegisterByteSizeObserverCheap(sample));
      assertEquals(directBytes.length, observeSize(coder, sample));

      Wide68Bean decoded = coder.decode(new ByteArrayInputStream(directBytes));
      assertEquals(asRow, coder.getToRowFunction().apply(decoded));
      if (sparseNulls) {
        assertNull(decoded.getS01());
        assertNull(decoded.getS17());
        assertNull(decoded.getS33());
      }
    }

    // Exercise chunk bit-31 null (s29 is field index 63 = chunk 1 bit 31 in alphabetical bean
    // order)
    // and Java serialization round-trip of chunked JavaBean SchemaCoder.
    SchemaCoder<Wide68Bean> cloned = SerializableUtils.clone(coder);
    assertTrue(cloned.hasDirectCoder());
    Wide68Bean bit31Null = Wide68Bean.sample(false);
    bit31Null.setS29(null);
    bit31Null.resetGetterCounts();
    byte[] bit31Bytes = encode(cloned, bit31Null);
    for (int i = 0; i < 34; i++) {
      assertEquals(1, bit31Null.strGetterCounts[i]);
    }
    Wide68Bean decodedBit31 = cloned.decode(new ByteArrayInputStream(bit31Bytes));
    assertNull(decodedBit31.getS29());
    assertEquals(
        cloned.getToRowFunction().apply(bit31Null), cloned.getToRowFunction().apply(decodedBit31));

    // Null in non-nullable reference field s00 must throw RuntimeException in nullScanBeanC* and
    // ByteSizeChunkImpl (emitThrowNullNonNullable).
    Wide68Bean missingReq = Wide68Bean.sample(false);
    missingReq.clearRequiredS00ForTest();
    RuntimeException encNullEx =
        assertThrows(RuntimeException.class, () -> encode(coder, missingReq));
    assertTrue(
        encNullEx.getMessage() != null
            && encNullEx.getMessage().contains("Null value set on non-nullable field"));
    RuntimeException sizeNullEx =
        assertThrows(RuntimeException.class, () -> observeSize(coder, missingReq));
    assertTrue(
        sizeNullEx.getMessage() != null
            && sizeNullEx.getMessage().contains("Null value set on non-nullable field"));
  }

  /** 68-field strictly non-nullable JavaBean exercising !nullableHeader && !isPojo chunked code. */
  @DefaultSchema(JavaBeanSchema.class)
  public static class Wide68NonNullBean {
    private int i00, i01, i02, i03, i04, i05, i06, i07, i08, i09;
    private int i10, i11, i12, i13, i14, i15, i16, i17, i18, i19;
    private int i20, i21, i22, i23, i24, i25, i26, i27, i28, i29;
    private int i30, i31, i32, i33;
    private String s00 = "", s01 = "", s02 = "", s03 = "", s04 = "", s05 = "", s06 = "", s07 = "";
    private String s08 = "", s09 = "", s10 = "", s11 = "", s12 = "", s13 = "", s14 = "", s15 = "";
    private String s16 = "", s17 = "", s18 = "", s19 = "", s20 = "", s21 = "", s22 = "", s23 = "";
    private String s24 = "", s25 = "", s26 = "", s27 = "", s28 = "", s29 = "", s30 = "", s31 = "";
    private String s32 = "", s33 = "";

    public Wide68NonNullBean() {}

    static Wide68NonNullBean sample() {
      Wide68NonNullBean b = new Wide68NonNullBean();
      b.i00 = 1;
      b.i33 = 34;
      b.s00 = "first";
      b.s33 = "last";
      return b;
    }

    public int getI00() {
      return i00;
    }

    public void setI00(int v) {
      i00 = v;
    }

    public int getI01() {
      return i01;
    }

    public void setI01(int v) {
      i01 = v;
    }

    public int getI02() {
      return i02;
    }

    public void setI02(int v) {
      i02 = v;
    }

    public int getI03() {
      return i03;
    }

    public void setI03(int v) {
      i03 = v;
    }

    public int getI04() {
      return i04;
    }

    public void setI04(int v) {
      i04 = v;
    }

    public int getI05() {
      return i05;
    }

    public void setI05(int v) {
      i05 = v;
    }

    public int getI06() {
      return i06;
    }

    public void setI06(int v) {
      i06 = v;
    }

    public int getI07() {
      return i07;
    }

    public void setI07(int v) {
      i07 = v;
    }

    public int getI08() {
      return i08;
    }

    public void setI08(int v) {
      i08 = v;
    }

    public int getI09() {
      return i09;
    }

    public void setI09(int v) {
      i09 = v;
    }

    public int getI10() {
      return i10;
    }

    public void setI10(int v) {
      i10 = v;
    }

    public int getI11() {
      return i11;
    }

    public void setI11(int v) {
      i11 = v;
    }

    public int getI12() {
      return i12;
    }

    public void setI12(int v) {
      i12 = v;
    }

    public int getI13() {
      return i13;
    }

    public void setI13(int v) {
      i13 = v;
    }

    public int getI14() {
      return i14;
    }

    public void setI14(int v) {
      i14 = v;
    }

    public int getI15() {
      return i15;
    }

    public void setI15(int v) {
      i15 = v;
    }

    public int getI16() {
      return i16;
    }

    public void setI16(int v) {
      i16 = v;
    }

    public int getI17() {
      return i17;
    }

    public void setI17(int v) {
      i17 = v;
    }

    public int getI18() {
      return i18;
    }

    public void setI18(int v) {
      i18 = v;
    }

    public int getI19() {
      return i19;
    }

    public void setI19(int v) {
      i19 = v;
    }

    public int getI20() {
      return i20;
    }

    public void setI20(int v) {
      i20 = v;
    }

    public int getI21() {
      return i21;
    }

    public void setI21(int v) {
      i21 = v;
    }

    public int getI22() {
      return i22;
    }

    public void setI22(int v) {
      i22 = v;
    }

    public int getI23() {
      return i23;
    }

    public void setI23(int v) {
      i23 = v;
    }

    public int getI24() {
      return i24;
    }

    public void setI24(int v) {
      i24 = v;
    }

    public int getI25() {
      return i25;
    }

    public void setI25(int v) {
      i25 = v;
    }

    public int getI26() {
      return i26;
    }

    public void setI26(int v) {
      i26 = v;
    }

    public int getI27() {
      return i27;
    }

    public void setI27(int v) {
      i27 = v;
    }

    public int getI28() {
      return i28;
    }

    public void setI28(int v) {
      i28 = v;
    }

    public int getI29() {
      return i29;
    }

    public void setI29(int v) {
      i29 = v;
    }

    public int getI30() {
      return i30;
    }

    public void setI30(int v) {
      i30 = v;
    }

    public int getI31() {
      return i31;
    }

    public void setI31(int v) {
      i31 = v;
    }

    public int getI32() {
      return i32;
    }

    public void setI32(int v) {
      i32 = v;
    }

    public int getI33() {
      return i33;
    }

    public void setI33(int v) {
      i33 = v;
    }

    public String getS00() {
      return s00;
    }

    public void setS00(String v) {
      s00 = v;
    }

    public String getS01() {
      return s01;
    }

    public void setS01(String v) {
      s01 = v;
    }

    public String getS02() {
      return s02;
    }

    public void setS02(String v) {
      s02 = v;
    }

    public String getS03() {
      return s03;
    }

    public void setS03(String v) {
      s03 = v;
    }

    public String getS04() {
      return s04;
    }

    public void setS04(String v) {
      s04 = v;
    }

    public String getS05() {
      return s05;
    }

    public void setS05(String v) {
      s05 = v;
    }

    public String getS06() {
      return s06;
    }

    public void setS06(String v) {
      s06 = v;
    }

    public String getS07() {
      return s07;
    }

    public void setS07(String v) {
      s07 = v;
    }

    public String getS08() {
      return s08;
    }

    public void setS08(String v) {
      s08 = v;
    }

    public String getS09() {
      return s09;
    }

    public void setS09(String v) {
      s09 = v;
    }

    public String getS10() {
      return s10;
    }

    public void setS10(String v) {
      s10 = v;
    }

    public String getS11() {
      return s11;
    }

    public void setS11(String v) {
      s11 = v;
    }

    public String getS12() {
      return s12;
    }

    public void setS12(String v) {
      s12 = v;
    }

    public String getS13() {
      return s13;
    }

    public void setS13(String v) {
      s13 = v;
    }

    public String getS14() {
      return s14;
    }

    public void setS14(String v) {
      s14 = v;
    }

    public String getS15() {
      return s15;
    }

    public void setS15(String v) {
      s15 = v;
    }

    public String getS16() {
      return s16;
    }

    public void setS16(String v) {
      s16 = v;
    }

    public String getS17() {
      return s17;
    }

    public void setS17(String v) {
      s17 = v;
    }

    public String getS18() {
      return s18;
    }

    public void setS18(String v) {
      s18 = v;
    }

    public String getS19() {
      return s19;
    }

    public void setS19(String v) {
      s19 = v;
    }

    public String getS20() {
      return s20;
    }

    public void setS20(String v) {
      s20 = v;
    }

    public String getS21() {
      return s21;
    }

    public void setS21(String v) {
      s21 = v;
    }

    public String getS22() {
      return s22;
    }

    public void setS22(String v) {
      s22 = v;
    }

    public String getS23() {
      return s23;
    }

    public void setS23(String v) {
      s23 = v;
    }

    public String getS24() {
      return s24;
    }

    public void setS24(String v) {
      s24 = v;
    }

    public String getS25() {
      return s25;
    }

    public void setS25(String v) {
      s25 = v;
    }

    public String getS26() {
      return s26;
    }

    public void setS26(String v) {
      s26 = v;
    }

    public String getS27() {
      return s27;
    }

    public void setS27(String v) {
      s27 = v;
    }

    public String getS28() {
      return s28;
    }

    public void setS28(String v) {
      s28 = v;
    }

    public String getS29() {
      return s29;
    }

    public void setS29(String v) {
      s29 = v;
    }

    public String getS30() {
      return s30;
    }

    public void setS30(String v) {
      s30 = v;
    }

    public String getS31() {
      return s31;
    }

    public void setS31(String v) {
      s31 = v;
    }

    public String getS32() {
      return s32;
    }

    public void setS32(String v) {
      s32 = v;
    }

    public String getS33() {
      return s33;
    }

    public void setS33(String v) {
      s33 = v;
    }
  }

  /**
   * 69-field nullable JavaBean nesting a 68-field nullable JavaBean to exercise nested {@code
   * RefScratchPool} re-entrancy and verify outer cached refs are not clobbered by inner chunked
   * encode.
   */
  @DefaultSchema(JavaBeanSchema.class)
  public static class Wide69NestedBean extends Wide68Bean {
    private @Nullable Wide68Bean child;
    transient int childGetterCount;

    public Wide69NestedBean() {
      this.child = new Wide68Bean();
    }

    public @Nullable Wide68Bean getChild() {
      childGetterCount++;
      return child;
    }

    public void setChild(@Nullable Wide68Bean child) {
      this.child = child;
    }
  }

  /**
   * 68-field strictly non-nullable POJO exercising !nullableHeader, staticEncoding, and
   * ChunkedByteSizeImpl.
   */
  @DefaultSchema(JavaFieldSchema.class)
  public static class Wide68NonNullPojo {
    public byte fByte = 3;
    public short fShort = -12;
    public int fInt = 1000;
    public long fLong = 1_000_000_000L;
    public float fFloat = 2.5f;
    public double fDouble = 3.25;
    public boolean fBool = true;
    public String fStr = "hello";
    public byte[] fBytes = new byte[] {1, 2, 3};
    public BigDecimal fDec = new BigDecimal("12.34");
    public LocalDate fDate = LocalDate.of(2026, 1, 2);
    public Status fStatus = Status.ACTIVE;
    public java.util.Collection<String> fTags = Arrays.asList("t1", "t2");
    public java.util.Collection<NestedItem> fItems =
        Collections.singletonList(new NestedItem("item", 2, 4.5));
    public NestedItem fNested = new NestedItem("nested", 7, 8.5);
    public int p00, p01, p02, p03, p04, p05, p06, p07, p08, p09;
    public int p10, p11, p12, p13, p14, p15, p16, p17, p18, p19;
    public int p20, p21, p22, p23, p24, p25, p26, p27, p28, p29;
    public int p30, p31, p32, p33, p34, p35, p36, p37, p38, p39;
    public int p40, p41, p42, p43, p44, p45, p46, p47, p48, p49;
    public int p50, p51, p52;

    public Wide68NonNullPojo() {}
  }

  /** 68-field all-primitive POJO exercising !needsScratch decode and ByteSizeChunkImpl. */
  @DefaultSchema(JavaFieldSchema.class)
  public static class Wide68PrimitivesPojo {
    public int i00, i01, i02, i03, i04, i05, i06, i07, i08, i09;
    public int i10, i11, i12, i13, i14, i15, i16, i17, i18, i19;
    public int i20, i21, i22, i23, i24, i25, i26, i27, i28, i29;
    public int i30, i31, i32, i33;
    public long l00, l01, l02, l03, l04, l05, l06, l07, l08, l09;
    public long l10, l11, l12, l13, l14, l15, l16, l17, l18, l19;
    public long l20, l21, l22, l23, l24, l25, l26, l27, l28, l29;
    public long l30, l31, l32, l33;

    public Wide68PrimitivesPojo() {}
  }

  /**
   * 68-field nullable POJO with Map/String/Nested to test ByteSizeChunkImpl Map & SUB_ROW branches.
   */
  @DefaultSchema(JavaFieldSchema.class)
  public static class Wide68MapNullablePojo {
    public @Nullable Map<String, Long> fMap;
    public @Nullable String fStr;
    public @Nullable NestedItem fNested;
    public @Nullable Integer fBoxInt;
    public int p00, p01, p02, p03, p04, p05, p06, p07, p08, p09;
    public int p10, p11, p12, p13, p14, p15, p16, p17, p18, p19;
    public int p20, p21, p22, p23, p24, p25, p26, p27, p28, p29;
    public int p30, p31, p32, p33, p34, p35, p36, p37, p38, p39;
    public int p40, p41, p42, p43, p44, p45, p46, p47, p48, p49;
    public int p50, p51, p52, p53, p54, p55, p56, p57, p58, p59;
    public int p60, p61, p62, p63;

    public Wide68MapNullablePojo() {}
  }

  /** 520-field POJO exceeding MAX_CHUNKED_DIRECT_FIELDS (512) to verify clean fallback. */
  @DefaultSchema(JavaFieldSchema.class)
  public static class Wide520Pojo {
    public int f000,
        f001,
        f002,
        f003,
        f004,
        f005,
        f006,
        f007,
        f008,
        f009,
        f010,
        f011,
        f012,
        f013,
        f014,
        f015,
        f016,
        f017,
        f018,
        f019;
    public int f020,
        f021,
        f022,
        f023,
        f024,
        f025,
        f026,
        f027,
        f028,
        f029,
        f030,
        f031,
        f032,
        f033,
        f034,
        f035,
        f036,
        f037,
        f038,
        f039;
    public int f040,
        f041,
        f042,
        f043,
        f044,
        f045,
        f046,
        f047,
        f048,
        f049,
        f050,
        f051,
        f052,
        f053,
        f054,
        f055,
        f056,
        f057,
        f058,
        f059;
    public int f060,
        f061,
        f062,
        f063,
        f064,
        f065,
        f066,
        f067,
        f068,
        f069,
        f070,
        f071,
        f072,
        f073,
        f074,
        f075,
        f076,
        f077,
        f078,
        f079;
    public int f080,
        f081,
        f082,
        f083,
        f084,
        f085,
        f086,
        f087,
        f088,
        f089,
        f090,
        f091,
        f092,
        f093,
        f094,
        f095,
        f096,
        f097,
        f098,
        f099;
    public int f100,
        f101,
        f102,
        f103,
        f104,
        f105,
        f106,
        f107,
        f108,
        f109,
        f110,
        f111,
        f112,
        f113,
        f114,
        f115,
        f116,
        f117,
        f118,
        f119;
    public int f120,
        f121,
        f122,
        f123,
        f124,
        f125,
        f126,
        f127,
        f128,
        f129,
        f130,
        f131,
        f132,
        f133,
        f134,
        f135,
        f136,
        f137,
        f138,
        f139;
    public int f140,
        f141,
        f142,
        f143,
        f144,
        f145,
        f146,
        f147,
        f148,
        f149,
        f150,
        f151,
        f152,
        f153,
        f154,
        f155,
        f156,
        f157,
        f158,
        f159;
    public int f160,
        f161,
        f162,
        f163,
        f164,
        f165,
        f166,
        f167,
        f168,
        f169,
        f170,
        f171,
        f172,
        f173,
        f174,
        f175,
        f176,
        f177,
        f178,
        f179;
    public int f180,
        f181,
        f182,
        f183,
        f184,
        f185,
        f186,
        f187,
        f188,
        f189,
        f190,
        f191,
        f192,
        f193,
        f194,
        f195,
        f196,
        f197,
        f198,
        f199;
    public int f200,
        f201,
        f202,
        f203,
        f204,
        f205,
        f206,
        f207,
        f208,
        f209,
        f210,
        f211,
        f212,
        f213,
        f214,
        f215,
        f216,
        f217,
        f218,
        f219;
    public int f220,
        f221,
        f222,
        f223,
        f224,
        f225,
        f226,
        f227,
        f228,
        f229,
        f230,
        f231,
        f232,
        f233,
        f234,
        f235,
        f236,
        f237,
        f238,
        f239;
    public int f240,
        f241,
        f242,
        f243,
        f244,
        f245,
        f246,
        f247,
        f248,
        f249,
        f250,
        f251,
        f252,
        f253,
        f254,
        f255,
        f256,
        f257,
        f258,
        f259;
    public int f260,
        f261,
        f262,
        f263,
        f264,
        f265,
        f266,
        f267,
        f268,
        f269,
        f270,
        f271,
        f272,
        f273,
        f274,
        f275,
        f276,
        f277,
        f278,
        f279;
    public int f280,
        f281,
        f282,
        f283,
        f284,
        f285,
        f286,
        f287,
        f288,
        f289,
        f290,
        f291,
        f292,
        f293,
        f294,
        f295,
        f296,
        f297,
        f298,
        f299;
    public int f300,
        f301,
        f302,
        f303,
        f304,
        f305,
        f306,
        f307,
        f308,
        f309,
        f310,
        f311,
        f312,
        f313,
        f314,
        f315,
        f316,
        f317,
        f318,
        f319;
    public int f320,
        f321,
        f322,
        f323,
        f324,
        f325,
        f326,
        f327,
        f328,
        f329,
        f330,
        f331,
        f332,
        f333,
        f334,
        f335,
        f336,
        f337,
        f338,
        f339;
    public int f340,
        f341,
        f342,
        f343,
        f344,
        f345,
        f346,
        f347,
        f348,
        f349,
        f350,
        f351,
        f352,
        f353,
        f354,
        f355,
        f356,
        f357,
        f358,
        f359;
    public int f360,
        f361,
        f362,
        f363,
        f364,
        f365,
        f366,
        f367,
        f368,
        f369,
        f370,
        f371,
        f372,
        f373,
        f374,
        f375,
        f376,
        f377,
        f378,
        f379;
    public int f380,
        f381,
        f382,
        f383,
        f384,
        f385,
        f386,
        f387,
        f388,
        f389,
        f390,
        f391,
        f392,
        f393,
        f394,
        f395,
        f396,
        f397,
        f398,
        f399;
    public int f400,
        f401,
        f402,
        f403,
        f404,
        f405,
        f406,
        f407,
        f408,
        f409,
        f410,
        f411,
        f412,
        f413,
        f414,
        f415,
        f416,
        f417,
        f418,
        f419;
    public int f420,
        f421,
        f422,
        f423,
        f424,
        f425,
        f426,
        f427,
        f428,
        f429,
        f430,
        f431,
        f432,
        f433,
        f434,
        f435,
        f436,
        f437,
        f438,
        f439;
    public int f440,
        f441,
        f442,
        f443,
        f444,
        f445,
        f446,
        f447,
        f448,
        f449,
        f450,
        f451,
        f452,
        f453,
        f454,
        f455,
        f456,
        f457,
        f458,
        f459;
    public int f460,
        f461,
        f462,
        f463,
        f464,
        f465,
        f466,
        f467,
        f468,
        f469,
        f470,
        f471,
        f472,
        f473,
        f474,
        f475,
        f476,
        f477,
        f478,
        f479;
    public int f480,
        f481,
        f482,
        f483,
        f484,
        f485,
        f486,
        f487,
        f488,
        f489,
        f490,
        f491,
        f492,
        f493,
        f494,
        f495,
        f496,
        f497,
        f498,
        f499;
    public int f500,
        f501,
        f502,
        f503,
        f504,
        f505,
        f506,
        f507,
        f508,
        f509,
        f510,
        f511,
        f512,
        f513,
        f514,
        f515,
        f516,
        f517,
        f518,
        f519;

    public Wide520Pojo() {}
  }

  @Test
  public void testChunkedDirectSchemaCoderNonNullableStaticRichEvolutionAndErrors()
      throws Exception {
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<Wide68NonNullPojo> coder = registry.getSchemaCoder(Wide68NonNullPojo.class);
    assertEquals(68, coder.getSchema().getFieldCount());
    assertFalse(coder.getSchema().hasNullableFields());
    assertTrue(coder.hasDirectCoder());

    Wide68NonNullPojo sample = new Wide68NonNullPojo();
    sample.p52 = 999;
    RowCoder rowCoder = RowCoder.of(coder.getSchema());
    byte[] directBytes = encode(coder, sample);
    Row asRow = coder.getToRowFunction().apply(sample);
    assertArrayEquals(encode(rowCoder, asRow), directBytes);
    assertEquals(directBytes.length, observeSize(coder, sample));
    assertEquals(
        asRow, coder.getToRowFunction().apply(coder.decode(new ByteArrayInputStream(directBytes))));

    // DirectSchemaCoder returns false for isRegisterByteSizeObserverCheap (preserving sampling),
    // while registerByteSizeObserver still uses lazy observation for CountingObservableCollection.
    assertFalse(coder.isRegisterByteSizeObserverCheap(null));
    assertFalse(coder.isRegisterByteSizeObserverCheap(sample));
    sample.fTags = new CountingObservableCollection<>(Arrays.asList("a", "b"));
    sample.fItems = new CountingObservableCollection<>(Collections.singletonList(sample.fNested));
    assertFalse(coder.isRegisterByteSizeObserverCheap(sample));
    ElementByteSizeObserver lazyObs =
        new ElementByteSizeObserver() {
          @Override
          protected void reportElementSize(long elementByteSize) {}
        };
    coder.registerByteSizeObserver(sample, lazyObs);
    assertTrue(lazyObs.getIsLazy());

    // Null in non-nullable reference field throws RuntimeException in encode and byteSize.
    sample.fStr = null;
    assertThrows(RuntimeException.class, () -> encode(coder, sample));
    assertThrows(RuntimeException.class, () -> observeSize(coder, sample));
    sample.fStr = "restored";

    // Null top-level value throws CoderException in encode and registerByteSizeObserver.
    assertThrows(CoderException.class, () -> encode(coder, null));
    assertThrows(CoderException.class, () -> observeSize(coder, null));

    // Negative nullByteLen throws CoderException.
    ByteArrayOutputStream negNullStream = new ByteArrayOutputStream();
    VarInt.encode(68, negNullStream);
    VarInt.encode(-1, negNullStream);
    assertThrows(
        CoderException.class,
        () -> coder.decode(new ByteArrayInputStream(negNullStream.toByteArray())));

    // Non-nullable wide POJO decoding a stream with nullByteLen > 0 hits decodeEvolvedAfterNullLen.
    Wide68NonNullPojo freshSample = new Wide68NonNullPojo();
    freshSample.p52 = 999;
    byte[] freshBytes = encode(coder, freshSample);
    ByteArrayOutputStream withEmptyNonZeroBitmap = new ByteArrayOutputStream();
    VarInt.encode(68, withEmptyNonZeroBitmap);
    VarInt.encode(1, withEmptyNonZeroBitmap);
    withEmptyNonZeroBitmap.write(0); // 1-byte all-zero bitmap
    byte[] rawNoHeader = Arrays.copyOfRange(freshBytes, 2, freshBytes.length);
    withEmptyNonZeroBitmap.write(rawNoHeader);
    Wide68NonNullPojo evolvedNullBitmap =
        coder.decode(new ByteArrayInputStream(withEmptyNonZeroBitmap.toByteArray()));
    assertEquals(
        coder.getToRowFunction().apply(freshSample),
        coder.getToRowFunction().apply(evolvedNullBitmap));

    // Wide staticEncoding DirectSchemaCoder + encoding position override.
    JavaFieldSchema provider = new JavaFieldSchema();
    Schema staticSchema =
        Schema.builder()
            .addFields(coder.getSchema().getFields())
            .setOptions(
                Schema.Options.builder()
                    .setOption("beam:option:row:static_encoding", FieldType.BOOLEAN, true)
                    .build())
            .build();
    SchemaCoder<Wide68NonNullPojo> staticCoder =
        SchemaCoder.of(
            staticSchema,
            TypeDescriptor.of(Wide68NonNullPojo.class),
            provider
            .new ToRowWithValueGetters<>(staticSchema, TypeDescriptor.of(Wide68NonNullPojo.class)),
            provider.fromRowFunction(TypeDescriptor.of(Wide68NonNullPojo.class)));
    assertTrue(staticCoder.hasDirectCoder());
    byte[] staticDirect = encode(staticCoder, freshSample);
    byte[] staticRow =
        encode(RowCoder.of(staticSchema), staticCoder.getToRowFunction().apply(freshSample));
    assertArrayEquals(staticRow, staticDirect);
    assertEquals(staticDirect.length, observeSize(staticCoder, freshSample));
    assertEquals(
        staticCoder.getToRowFunction().apply(freshSample),
        staticCoder
            .getToRowFunction()
            .apply(staticCoder.decode(new ByteArrayInputStream(staticDirect))));

    Schema reorderedSchema = Schema.builder().addFields(coder.getSchema().getFields()).build();
    Map<String, Integer> revPos = new HashMap<>();
    for (int i = 0; i < 68; i++) {
      revPos.put(reorderedSchema.getField(i).getName(), 67 - i);
    }
    RowCoderGenerator.overrideEncodingPositions(
        Objects.requireNonNull(reorderedSchema.getUUID()), revPos);
    SchemaCoder<Wide68NonNullPojo> reorderedCoder =
        SchemaCoder.of(
            reorderedSchema,
            TypeDescriptor.of(Wide68NonNullPojo.class),
            provider
            .new ToRowWithValueGetters<>(
                reorderedSchema, TypeDescriptor.of(Wide68NonNullPojo.class)),
            provider.fromRowFunction(TypeDescriptor.of(Wide68NonNullPojo.class)));
    assertTrue(reorderedCoder.hasDirectCoder());
    byte[] reordDirect = encode(reorderedCoder, freshSample);
    assertArrayEquals(
        encode(RowCoder.of(reorderedSchema), reorderedCoder.getToRowFunction().apply(freshSample)),
        reordDirect);
    assertEquals(reordDirect.length, observeSize(reorderedCoder, freshSample));
    assertEquals(
        reorderedCoder.getToRowFunction().apply(freshSample),
        reorderedCoder
            .getToRowFunction()
            .apply(reorderedCoder.decode(new ByteArrayInputStream(reordDirect))));
    Wide68NonNullPojo nullNonNullStr = new Wide68NonNullPojo();
    nullNonNullStr.fStr = null;
    RuntimeException reordEncErr =
        assertThrows(RuntimeException.class, () -> encode(reorderedCoder, nullNonNullStr));
    assertTrue(reordEncErr.getMessage().contains("fStr"));
    RuntimeException reordSizeErr =
        assertThrows(RuntimeException.class, () -> observeSize(reorderedCoder, nullNonNullStr));
    assertTrue(reordSizeErr.getMessage().contains("fStr"));

    // All-primitive wide POJO (!needsScratch decode), both normal and staticEncoding.
    SchemaCoder<Wide68PrimitivesPojo> primCoder =
        registry.getSchemaCoder(Wide68PrimitivesPojo.class);
    assertTrue(primCoder.hasDirectCoder());
    Wide68PrimitivesPojo prim = new Wide68PrimitivesPojo();
    prim.i00 = 11;
    prim.i33 = -22;
    prim.l00 = 1_000_000_000L;
    prim.l33 = -99L;
    assertFalse(primCoder.isRegisterByteSizeObserverCheap(prim));
    assertFalse(primCoder.isRegisterByteSizeObserverCheap(null));
    byte[] primBytes = encode(primCoder, prim);
    assertEquals(primBytes.length, observeSize(primCoder, prim));
    assertEquals(
        primCoder.getToRowFunction().apply(prim),
        primCoder.getToRowFunction().apply(primCoder.decode(new ByteArrayInputStream(primBytes))));

    Schema staticPrimSchema =
        Schema.builder()
            .addFields(primCoder.getSchema().getFields())
            .setOptions(
                Schema.Options.builder()
                    .setOption("beam:option:row:static_encoding", FieldType.BOOLEAN, true)
                    .build())
            .build();
    SchemaCoder<Wide68PrimitivesPojo> staticPrimCoder =
        SchemaCoder.of(
            staticPrimSchema,
            TypeDescriptor.of(Wide68PrimitivesPojo.class),
            provider
            .new ToRowWithValueGetters<>(
                staticPrimSchema, TypeDescriptor.of(Wide68PrimitivesPojo.class)),
            provider.fromRowFunction(TypeDescriptor.of(Wide68PrimitivesPojo.class)));
    assertTrue(staticPrimCoder.hasDirectCoder());
    byte[] staticPrimBytes = encode(staticPrimCoder, prim);
    assertArrayEquals(
        encode(RowCoder.of(staticPrimSchema), staticPrimCoder.getToRowFunction().apply(prim)),
        staticPrimBytes);
    assertEquals(staticPrimBytes.length, observeSize(staticPrimCoder, prim));
    assertEquals(
        staticPrimCoder.getToRowFunction().apply(prim),
        staticPrimCoder
            .getToRowFunction()
            .apply(staticPrimCoder.decode(new ByteArrayInputStream(staticPrimBytes))));

    // Nullable Map + SUB_ROW & evolution/primitive-null/truncated-stream errors.
    SchemaCoder<Wide68MapNullablePojo> mapCoder =
        registry.getSchemaCoder(Wide68MapNullablePojo.class);
    assertTrue(mapCoder.hasDirectCoder());
    Wide68MapNullablePojo mp = new Wide68MapNullablePojo();
    assertFalse(mapCoder.isRegisterByteSizeObserverCheap(mp));
    mp.fMap = ImmutableMap.of("k", 7L);
    assertFalse(mapCoder.isRegisterByteSizeObserverCheap(mp));
    byte[] mpBytes = encode(mapCoder, mp);
    assertEquals(mpBytes.length, observeSize(mapCoder, mp));
    assertEquals(
        mapCoder.getToRowFunction().apply(mp),
        mapCoder.getToRowFunction().apply(mapCoder.decode(new ByteArrayInputStream(mpBytes))));

    // Schema evolution on chunked DirectSchemaCoder: stream with 69 fields (extra trailing int).
    Schema s69 =
        Schema.builder()
            .addFields(mapCoder.getSchema().getFields())
            .addInt32Field("extra_69")
            .build();
    Object[] vals69 = new Object[69];
    Row mpRow = mapCoder.getToRowFunction().apply(mp);
    for (int i = 0; i < 68; i++) {
      vals69[i] = mpRow.getValue(i);
    }
    vals69[68] = 777;
    byte[] bytes69 = encode(RowCoder.of(s69), Row.attachValues(s69, vals69));
    Wide68MapNullablePojo decFrom69 = mapCoder.decode(new ByteArrayInputStream(bytes69));
    assertEquals(mpRow, mapCoder.getToRowFunction().apply(decFrom69));

    // Wide non-nullable JavaBean (!nullableHeader && !isPojo) normal + staticEncoding.
    SchemaCoder<Wide68NonNullBean> nnBeanCoder = registry.getSchemaCoder(Wide68NonNullBean.class);
    assertEquals(68, nnBeanCoder.getSchema().getFieldCount());
    assertFalse(nnBeanCoder.getSchema().hasNullableFields());
    assertTrue(nnBeanCoder.hasDirectCoder());
    Wide68NonNullBean nnBean = Wide68NonNullBean.sample();
    byte[] nnBeanBytes = encode(nnBeanCoder, nnBean);
    Row nnBeanRow = nnBeanCoder.getToRowFunction().apply(nnBean);
    assertArrayEquals(encode(RowCoder.of(nnBeanCoder.getSchema()), nnBeanRow), nnBeanBytes);
    assertEquals(nnBeanBytes.length, observeSize(nnBeanCoder, nnBean));
    assertEquals(
        nnBeanRow,
        nnBeanCoder
            .getToRowFunction()
            .apply(nnBeanCoder.decode(new ByteArrayInputStream(nnBeanBytes))));

    JavaBeanSchema beanProvider = new JavaBeanSchema();
    Schema staticBeanSchema =
        Schema.builder()
            .addFields(nnBeanCoder.getSchema().getFields())
            .setOptions(
                Schema.Options.builder()
                    .setOption("beam:option:row:static_encoding", FieldType.BOOLEAN, true)
                    .build())
            .build();
    SchemaCoder<Wide68NonNullBean> staticBeanCoder =
        SchemaCoder.of(
            staticBeanSchema,
            TypeDescriptor.of(Wide68NonNullBean.class),
            beanProvider
            .new ToRowWithValueGetters<>(
                staticBeanSchema, TypeDescriptor.of(Wide68NonNullBean.class)),
            beanProvider.fromRowFunction(TypeDescriptor.of(Wide68NonNullBean.class)));
    assertTrue(staticBeanCoder.hasDirectCoder());
    byte[] staticBeanBytes = encode(staticBeanCoder, nnBean);
    assertArrayEquals(
        encode(RowCoder.of(staticBeanSchema), staticBeanCoder.getToRowFunction().apply(nnBean)),
        staticBeanBytes);
    assertEquals(
        staticBeanCoder.getToRowFunction().apply(nnBean),
        staticBeanCoder
            .getToRowFunction()
            .apply(staticBeanCoder.decode(new ByteArrayInputStream(staticBeanBytes))));

    // Bit-31 null, streamFieldCount < count evolution (139 -> 140), primitive null -> NPE,
    // truncated stream -> CoderException (both catch0 and catch1), oversized nullByteLen > 512,
    // and clone on Wide140Pojo.
    SchemaCoder<Wide140Pojo> wide140Coder =
        SerializableUtils.clone(registry.getSchemaCoder(Wide140Pojo.class));
    assertTrue(wide140Coder.hasDirectCoder());
    Wide140Pojo nonNull140 = Wide140Pojo.sample(false);
    byte[] b140NoNulls = encode(wide140Coder, nonNull140);
    ByteArrayInputStream noNullsHeader = new ByteArrayInputStream(b140NoNulls);
    assertEquals(140, VarInt.decodeInt(noNullsHeader));
    assertEquals(0, VarInt.decodeInt(noNullsHeader));

    Wide140Pojo bit31Pojo = Wide140Pojo.sample(false);
    bit31Pojo.s22 = null; // pos 127 = chunk 3 bit 31 (sole & highest null bit -> nullByteLen == 16)
    byte[] b140 = encode(wide140Coder, bit31Pojo);
    ByteArrayInputStream bit31Header = new ByteArrayInputStream(b140);
    assertEquals(140, VarInt.decodeInt(bit31Header));
    assertEquals(16, VarInt.decodeInt(bit31Header));
    byte[] bit31Bitmap = new byte[16];
    assertEquals(16, bit31Header.read(bit31Bitmap));
    for (int i = 0; i < 15; i++) {
      assertEquals("Unexpected null bit in bitmap byte " + i, 0, bit31Bitmap[i]);
    }
    assertEquals((byte) 0x80, bit31Bitmap[15]);
    assertArrayEquals(
        encode(
            RowCoder.of(wide140Coder.getSchema()),
            wide140Coder.getToRowFunction().apply(bit31Pojo)),
        b140);
    assertEquals(b140.length, observeSize(wide140Coder, bit31Pojo));
    Wide140Pojo d140 = wide140Coder.decode(new ByteArrayInputStream(b140));
    assertNull(d140.s22);
    assertEquals(
        wide140Coder.getToRowFunction().apply(bit31Pojo),
        wide140Coder.getToRowFunction().apply(d140));

    // Oversized nullByteLen > 512 forces RowWireCodec#readNullBytes heap allocation on nullable
    // chunked wide decode.
    byte[] bit31Payload = new byte[bit31Header.available()];
    assertEquals(bit31Payload.length, bit31Header.read(bit31Payload));
    ByteArrayOutputStream oversizedNullStream = new ByteArrayOutputStream();
    VarInt.encode(140, oversizedNullStream);
    VarInt.encode(520, oversizedNullStream);
    oversizedNullStream.write(bit31Bitmap);
    oversizedNullStream.write(new byte[520 - bit31Bitmap.length]);
    oversizedNullStream.write(bit31Payload);
    byte[] oversizedBytes = oversizedNullStream.toByteArray();
    Row oversizedExpected =
        RowCoder.of(wide140Coder.getSchema()).decode(new ByteArrayInputStream(oversizedBytes));
    Wide140Pojo oversizedDecoded = wide140Coder.decode(new ByteArrayInputStream(oversizedBytes));
    assertNull(oversizedDecoded.s22);
    assertEquals(oversizedExpected, wide140Coder.getToRowFunction().apply(oversizedDecoded));

    // Growing evolution (139-field stream decoded by 140-field chunked DirectSchemaCoder).
    Schema s139 =
        Schema.builder().addFields(wide140Coder.getSchema().getFields().subList(0, 139)).build();
    Row row140 = wide140Coder.getToRowFunction().apply(bit31Pojo);
    Object[] vals139 = new Object[139];
    for (int i = 0; i < 139; i++) {
      vals139[i] = row140.getValue(i);
    }
    byte[] bytes139 = encode(RowCoder.of(s139), Row.attachValues(s139, vals139));
    Wide140Pojo decFrom139 = wide140Coder.decode(new ByteArrayInputStream(bytes139));
    assertNull(decFrom139.s34);
    assertEquals(bit31Pojo.i00, decFrom139.i00);
    assertEquals(bit31Pojo.s33, decFrom139.s33);
    // Truncated streams exercise both catch0 (nullByteLen == 0) and catch1 (nullByteLen > 0)
    // scratch release paths, followed by a clean decode verifying pool reuse.
    assertThrows(
        CoderException.class,
        () -> wide140Coder.decode(new ByteArrayInputStream(Arrays.copyOf(b140NoNulls, 20))));
    assertThrows(
        CoderException.class,
        () -> wide140Coder.decode(new ByteArrayInputStream(Arrays.copyOf(b140, 20))));
    assertEquals(
        wide140Coder.getToRowFunction().apply(nonNull140),
        wide140Coder
            .getToRowFunction()
            .apply(wide140Coder.decode(new ByteArrayInputStream(b140NoNulls))));
    // Null bit set on primitive field 0 (i00) throws NullPointerException (nullPrimitive).
    ByteArrayOutputStream primNullStream = new ByteArrayOutputStream();
    VarInt.encode(140, primNullStream);
    VarInt.encode(1, primNullStream);
    primNullStream.write(0x01); // field 0 (primitive int i00) marked null
    assertThrows(
        NullPointerException.class,
        () -> wide140Coder.decode(new ByteArrayInputStream(primNullStream.toByteArray())));

    // >512-field POJO falls back cleanly (!hasDirectCoder) and still round-trips.
    SchemaCoder<Wide520Pojo> wide520Coder = registry.getSchemaCoder(Wide520Pojo.class);
    assertEquals(520, wide520Coder.getSchema().getFieldCount());
    assertFalse(wide520Coder.hasDirectCoder());
    Wide520Pojo p520 = new Wide520Pojo();
    p520.f000 = 123;
    p520.f519 = 456;
    byte[] b520 = encode(wide520Coder, p520);
    Wide520Pojo d520 = wide520Coder.decode(new ByteArrayInputStream(b520));
    assertEquals(123, d520.f000);
    assertEquals(456, d520.f519);
  }

  @Test
  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testChunkedNoScratchNullableFixedChunkSkipBoundariesAndNestedRefPool()
      throws Exception {
    JavaFieldSchema provider = new JavaFieldSchema();

    // 1. 68-field POJO with chunk 0 = 32 fixed-size bytes (!chunkNeedsByteSize[0],
    // !chunkHasRefs[0])
    //    and chunks 1..2 = 36 nullable Integers (hasNullableFields && !needsScratch).
    Class<?> mixedClass =
        generateMixedByteAndNullableIntPojoClass(
            DirectSchemaCoderTest.class.getPackage().getName() + ".DirectPojo68ByteNullableInt",
            32,
            36);
    TypeDescriptor mixedTd = TypeDescriptor.of(mixedClass);
    Schema mixedSchema = provider.schemaFor(mixedTd);
    assertEquals(68, mixedSchema.getFieldCount());
    Coder<?> rawMixedDirect =
        DirectSchemaCoderGenerator.tryGenerate(
            mixedSchema,
            mixedTd,
            provider.new ToRowWithValueGetters<>(mixedSchema, mixedTd),
            provider.fromRowFunction(mixedTd));
    assertNotNull("Expected chunked DirectSchemaCoder for mixed 68-field POJO", rawMixedDirect);
    boolean hasSizeC0 = false;
    boolean hasSizeC1 = false;
    boolean hasSizeC2 = false;
    for (java.lang.reflect.Method m : rawMixedDirect.getClass().getDeclaredMethods()) {
      if ("sizeC0".equals(m.getName())) {
        hasSizeC0 = true;
      } else if ("sizeC1".equals(m.getName())) {
        hasSizeC1 = true;
      } else if ("sizeC2".equals(m.getName())) {
        hasSizeC2 = true;
      }
    }
    assertFalse("All-byte chunk 0 must omit sizeC0 (!chunkNeedsByteSize[0])", hasSizeC0);
    assertTrue("Nullable-int chunk 1 must emit sizeC1", hasSizeC1);
    assertTrue("Nullable-int chunk 2 must emit sizeC2", hasSizeC2);

    SchemaCoder mixedCoder =
        SchemaCoder.of(
            mixedSchema,
            mixedTd,
            provider.toRowFunction(mixedTd),
            provider.fromRowFunction(mixedTd));
    assertTrue(mixedCoder.hasDirectCoder());
    RowCoder mixedRowCoder = RowCoder.of(mixedSchema);

    Field[] mixedFields = new Field[68];
    for (int i = 0; i < 68; i++) {
      mixedFields[i] = mixedClass.getField(mixedSchema.getField(i).getName());
    }
    byte[] lastMixedNullBytes = null;
    for (boolean withNulls : new boolean[] {false, true}) {
      Object inst = mixedClass.getDeclaredConstructor().newInstance();
      for (int i = 0; i < 32; i++) {
        mixedFields[i].setByte(inst, (byte) (i - 16));
      }
      for (int i = 32; i < 68; i++) {
        mixedFields[i].set(inst, (withNulls && (i == 32 || i == 67)) ? null : (i * 100));
      }
      byte[] directBytes = encode(mixedCoder, inst);
      ByteArrayInputStream hdr = new ByteArrayInputStream(directBytes);
      assertEquals(68, VarInt.decodeInt(hdr));
      assertEquals(withNulls ? 9 : 0, VarInt.decodeInt(hdr));
      Row asRow = (Row) mixedCoder.getToRowFunction().apply(inst);
      assertArrayEquals(encode(mixedRowCoder, asRow), directBytes);
      assertEquals(directBytes.length, observeSize(mixedCoder, inst));
      Object decoded = mixedCoder.decode(new ByteArrayInputStream(directBytes));
      assertEquals(asRow, mixedCoder.getToRowFunction().apply(decoded));
      if (withNulls) {
        lastMixedNullBytes = directBytes;
      }
    }
    // Truncated stream on !needsScratch && nullByteLen > 0 exercises catch1 (nullScratch only).
    final byte[] truncatedMixed = Arrays.copyOf(Objects.requireNonNull(lastMixedNullBytes), 12);
    assertThrows(
        CoderException.class, () -> mixedCoder.decode(new ByteArrayInputStream(truncatedMixed)));

    // 2. Exact MAX_CHUNKED_DIRECT_FIELDS (512) upper bound & first fallback (513).
    Class<?> pojo512Class =
        generateNullableStringPojoClass(
            DirectSchemaCoderTest.class.getPackage().getName() + ".DirectPojo512Test", 512);
    TypeDescriptor td512 = TypeDescriptor.of(pojo512Class);
    Schema schema512 = provider.schemaFor(td512);
    assertEquals(512, schema512.getFieldCount());
    SchemaCoder coder512 =
        SchemaCoder.of(
            schema512, td512, provider.toRowFunction(td512), provider.fromRowFunction(td512));
    assertTrue("Expected chunked DirectSchemaCoder for 512-field POJO", coder512.hasDirectCoder());
    RowCoder rowCoder512 = RowCoder.of(schema512);

    Field[] fields512 = new Field[512];
    for (int i = 0; i < 512; i++) {
      fields512[i] = pojo512Class.getField(schema512.getField(i).getName());
    }

    // 2a. All 512 non-null (nullByteLen == 0) and bit 511 sole null (64-byte bitmap, byte 63=0x80).
    for (boolean nullBit511 : new boolean[] {false, true}) {
      Object inst512 = pojo512Class.getDeclaredConstructor().newInstance();
      for (int i = 0; i < 512; i++) {
        fields512[i].set(inst512, (nullBit511 && i == 511) ? null : ("v" + i));
      }
      byte[] direct512 = encode(coder512, inst512);
      ByteArrayInputStream hdr512 = new ByteArrayInputStream(direct512);
      assertEquals(512, VarInt.decodeInt(hdr512));
      int nullLen512 = VarInt.decodeInt(hdr512);
      assertEquals(nullBit511 ? 64 : 0, nullLen512);
      if (nullBit511) {
        byte[] bm512 = new byte[64];
        assertEquals(64, hdr512.read(bm512));
        for (int i = 0; i < 63; i++) {
          assertEquals(0, bm512[i]);
        }
        assertEquals((byte) 0x80, bm512[63]);
      }
      Row row512 = (Row) coder512.getToRowFunction().apply(inst512);
      assertArrayEquals(encode(rowCoder512, row512), direct512);
      assertEquals(direct512.length, observeSize(coder512, inst512));
      Object dec512 = coder512.decode(new ByteArrayInputStream(direct512));
      assertEquals(row512, coder512.getToRowFunction().apply(dec512));
    }

    // 2b. 513-field POJO is the exact first fallback above MAX_CHUNKED_DIRECT_FIELDS.
    Class<?> pojo513Class =
        generateNullableStringPojoClass(
            DirectSchemaCoderTest.class.getPackage().getName() + ".DirectPojo513Test", 513);
    TypeDescriptor td513 = TypeDescriptor.of(pojo513Class);
    Schema schema513 = provider.schemaFor(td513);
    assertEquals(513, schema513.getFieldCount());
    SchemaCoder coder513 =
        SchemaCoder.of(
            schema513, td513, provider.toRowFunction(td513), provider.fromRowFunction(td513));
    assertFalse("513-field POJO must fall back cleanly", coder513.hasDirectCoder());
    Object inst513 = pojo513Class.getDeclaredConstructor().newInstance();
    Field f513First = pojo513Class.getField(schema513.getField(0).getName());
    Field f513Last = pojo513Class.getField(schema513.getField(512).getName());
    f513First.set(inst513, "first-513");
    f513Last.set(inst513, "last-513");
    byte[] bytes513 = encode(coder513, inst513);
    Object dec513 = coder513.decode(new ByteArrayInputStream(bytes513));
    assertEquals("first-513", f513First.get(dec513));
    assertEquals("last-513", f513Last.get(dec513));

    // 3. Nested wide-in-wide JavaBean (69-field outer containing 68-field inner) exercising
    //    re-entrant RefScratchPool acquire/release and evaluate-once on both levels.
    SchemaRegistry registry = SchemaRegistry.createDefault();
    SchemaCoder<Wide69NestedBean> nestedBeanCoder = registry.getSchemaCoder(Wide69NestedBean.class);
    assertEquals(69, nestedBeanCoder.getSchema().getFieldCount());
    assertTrue(
        "Expected chunked DirectSchemaCoder for Wide69NestedBean",
        nestedBeanCoder.hasDirectCoder());
    RowCoder nestedBeanRowCoder = RowCoder.of(nestedBeanCoder.getSchema());

    for (int mode = 0; mode < 3; mode++) {
      boolean sparseNulls = mode != 0;
      boolean nullChild = mode == 2;
      Wide69NestedBean outer = new Wide69NestedBean();
      Wide68Bean.populate(outer, "outer-", sparseNulls);
      Wide68Bean child = null;
      if (!nullChild) {
        child = new Wide68Bean();
        Wide68Bean.populate(child, "child-", sparseNulls);
      }
      outer.setChild(child);
      outer.resetGetterCounts();
      outer.childGetterCount = 0;
      if (child != null) {
        child.resetGetterCounts();
      }

      byte[] directBytes = encode(nestedBeanCoder, outer);
      assertEquals(1, outer.childGetterCount);
      for (int i = 0; i < 34; i++) {
        assertEquals("Outer getter s" + i + " must be evaluated once", 1, outer.strGetterCounts[i]);
        if (child != null) {
          assertEquals(
              "Child getter s" + i + " must be evaluated once", 1, child.strGetterCounts[i]);
        }
      }

      Row expectedRow = nestedBeanCoder.getToRowFunction().apply(outer);
      assertArrayEquals(encode(nestedBeanRowCoder, expectedRow), directBytes);
      assertEquals(directBytes.length, observeSize(nestedBeanCoder, outer));

      Wide69NestedBean decoded = nestedBeanCoder.decode(new ByteArrayInputStream(directBytes));
      assertEquals(expectedRow, nestedBeanCoder.getToRowFunction().apply(decoded));
      if (nullChild) {
        assertNull(decoded.getChild());
      } else {
        assertNotNull(decoded.getChild());
        assertEquals("outer-0", decoded.getS00());
        assertEquals("child-0", decoded.getChild().getS00());
      }
    }

    // 4. Reversed overrideEncodingPositions on nullable wide schemas (encPos != rowIndex):
    //    (a) Wide68Bean covering null-bitmap indexing, highestNull byte size, and evaluate-once;
    //    (b) 66-field nullable POJO with a non-nullable reference field verifying NullScanChunkImpl
    //        and ByteSizeChunkImpl report spec.rowIndex (not spec.encPos) on null non-nullable.
    JavaBeanSchema beanProvider = new JavaBeanSchema();
    TypeDescriptor<Wide68Bean> beanTd = TypeDescriptor.of(Wide68Bean.class);
    Schema reordBeanSchema =
        Schema.builder().addFields(beanProvider.schemaFor(beanTd).getFields()).build();
    Map<String, Integer> revBeanPos = new HashMap<>();
    for (int i = 0; i < 68; i++) {
      revBeanPos.put(reordBeanSchema.getField(i).getName(), 67 - i);
    }
    RowCoderGenerator.overrideEncodingPositions(
        Objects.requireNonNull(reordBeanSchema.getUUID()), revBeanPos);
    SchemaCoder<Wide68Bean> reordBeanCoder =
        SchemaCoder.of(
            reordBeanSchema,
            beanTd,
            beanProvider.new ToRowWithValueGetters<>(reordBeanSchema, beanTd),
            beanProvider.fromRowFunction(beanTd));
    assertTrue(reordBeanCoder.hasDirectCoder());
    RowCoder reordBeanRowCoder = RowCoder.of(reordBeanSchema);
    for (boolean sparseNulls : new boolean[] {false, true}) {
      Wide68Bean b = Wide68Bean.sample(sparseNulls);
      b.resetGetterCounts();
      byte[] bBytes = encode(reordBeanCoder, b);
      for (int i = 0; i < 34; i++) {
        assertEquals(1, b.strGetterCounts[i]);
      }
      Row bRow = reordBeanCoder.getToRowFunction().apply(b);
      assertArrayEquals(encode(reordBeanRowCoder, bRow), bBytes);
      assertEquals(bBytes.length, observeSize(reordBeanCoder, b));
      assertEquals(
          bRow,
          reordBeanCoder
              .getToRowFunction()
              .apply(reordBeanCoder.decode(new ByteArrayInputStream(bBytes))));
    }

    DynamicType.Builder<Object> reqPojoBuilder =
        new ByteBuddy()
            .subclass(Object.class)
            .name(DirectSchemaCoderTest.class.getPackage().getName() + ".DirectPojo66ReordReq")
            .modifiers(Visibility.PUBLIC)
            .defineField("reqField", String.class, Visibility.PUBLIC);
    AnnotationDescription nullableAnn =
        AnnotationDescription.Builder.ofType(Nullable.class).build();
    for (int i = 0; i < 65; i++) {
      reqPojoBuilder =
          reqPojoBuilder
              .defineField(String.format("f%02d", i), String.class, Visibility.PUBLIC)
              .annotateField(nullableAnn);
    }
    Class<?> reqPojoClass =
        reqPojoBuilder
            .make()
            .load(
                DirectSchemaCoderTest.class.getClassLoader(),
                getClassLoadingStrategy(DirectSchemaCoderTest.class))
            .getLoaded();
    TypeDescriptor reqTd = TypeDescriptor.of(reqPojoClass);
    Schema reordReqSchema =
        Schema.builder().addFields(provider.schemaFor(reqTd).getFields()).build();
    Map<String, Integer> revReqPos = new HashMap<>();
    for (int i = 0; i < 66; i++) {
      revReqPos.put(reordReqSchema.getField(i).getName(), 65 - i);
    }
    RowCoderGenerator.overrideEncodingPositions(
        Objects.requireNonNull(reordReqSchema.getUUID()), revReqPos);
    SchemaCoder reqCoder =
        SchemaCoder.of(
            reordReqSchema,
            reqTd,
            provider.new ToRowWithValueGetters<>(reordReqSchema, reqTd),
            provider.fromRowFunction(reqTd));
    assertTrue(reqCoder.hasDirectCoder());
    RowCoder reqRowCoder = RowCoder.of(reordReqSchema);
    Object reqInst = reqPojoClass.getDeclaredConstructor().newInstance();
    Field reqField = reqPojoClass.getField("reqField");
    reqField.set(reqInst, "required-val");
    reqPojoClass.getField("f00").set(reqInst, "v0");
    reqPojoClass.getField("f64").set(reqInst, "v64");
    byte[] reqBytes = encode(reqCoder, reqInst);
    Row reqRow = (Row) reqCoder.getToRowFunction().apply(reqInst);
    assertArrayEquals(encode(reqRowCoder, reqRow), reqBytes);
    assertEquals(reqBytes.length, observeSize(reqCoder, reqInst));
    assertEquals(
        reqRow,
        reqCoder.getToRowFunction().apply(reqCoder.decode(new ByteArrayInputStream(reqBytes))));

    // Setting reqField = null must report "reqField" (spec.rowIndex) even though encPos !=
    // rowIndex.
    reqField.set(reqInst, null);
    RuntimeException nullScanErr =
        assertThrows(RuntimeException.class, () -> encode(reqCoder, reqInst));
    assertTrue(nullScanErr.getMessage().contains("reqField"));
    RuntimeException nullSizeErr =
        assertThrows(RuntimeException.class, () -> observeSize(reqCoder, reqInst));
    assertTrue(nullSizeErr.getMessage().contains("reqField"));
  }
}
