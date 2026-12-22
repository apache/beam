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
package org.apache.beam.sdk.schemas.transforms;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.AbstractSequentialList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.runners.TransformHierarchy;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.logicaltypes.Date;
import org.apache.beam.sdk.schemas.utils.SelectHelpers;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.Max;
import org.apache.beam.sdk.transforms.Min;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.Sample;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.DateTime;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Runner-less unit tests for {@link SchemaAggregateFn}. */
@RunWith(JUnit4.class)
public class SchemaAggregateFnTest {

  private static final class LastValueFn<T>
      extends CombineFn<@Nullable T, List<@Nullable T>, @Nullable T> {
    @Override
    public List<@Nullable T> createAccumulator() {
      return new ArrayList<>();
    }

    @Override
    public List<@Nullable T> addInput(List<@Nullable T> acc, @Nullable T input) {
      acc.add(input);
      return acc;
    }

    @Override
    public List<@Nullable T> mergeAccumulators(Iterable<List<@Nullable T>> accs) {
      List<@Nullable T> merged = new ArrayList<>();
      for (List<@Nullable T> a : accs) {
        merged.addAll(a);
      }
      return merged;
    }

    @Override
    public @Nullable T extractOutput(List<@Nullable T> acc) {
      return acc.isEmpty() ? null : acc.get(acc.size() - 1);
    }
  }

  private static final class ConstantOutputFn<T> extends CombineFn<Object, Integer, T> {
    private final T value;

    ConstantOutputFn(T value) {
      this.value = value;
    }

    @Override
    public Integer createAccumulator() {
      return 0;
    }

    @Override
    public Integer addInput(Integer acc, Object input) {
      return acc + 1;
    }

    @Override
    public Integer mergeAccumulators(Iterable<Integer> accs) {
      int sum = 0;
      for (Integer a : accs) {
        sum += a;
      }
      return sum;
    }

    @Override
    public T extractOutput(Integer acc) {
      return value;
    }
  }

  /** Logical type wrapping {@link Date} whose {@code toBaseType} can return null mid-chain. */
  private static final class NullableDateWrapperLogicalType
      implements LogicalType<String, LocalDate> {
    private static final FieldType BASE_TYPE = FieldType.logicalType(new Date());

    @Override
    public String getIdentifier() {
      return "test:nullable_date_wrapper:v1";
    }

    @Override
    public FieldType getArgumentType() {
      return FieldType.STRING;
    }

    @Override
    public FieldType getBaseType() {
      return BASE_TYPE;
    }

    @Override
    public @Nullable LocalDate toBaseType(String input) {
      return "NULL_BASE".equals(input) ? null : LocalDate.parse(input);
    }

    @Override
    public String toInputType(LocalDate base) {
      return base.toString();
    }
  }

  private static final class SumLongListFn extends CombineFn<List<Long>, Long, Long> {
    @Override
    public Long createAccumulator() {
      return 0L;
    }

    @Override
    public Long addInput(Long acc, List<Long> input) {
      long s = acc;
      for (Long v : input) {
        s += v;
      }
      return s;
    }

    @Override
    public Long mergeAccumulators(Iterable<Long> accs) {
      long s = 0L;
      for (Long a : accs) {
        s += a;
      }
      return s;
    }

    @Override
    public Long extractOutput(Long acc) {
      return acc;
    }
  }

  private static final class SumRowFieldsFn extends CombineFn<Row, Long, Long> {
    @Override
    public Long createAccumulator() {
      return 0L;
    }

    @Override
    public Long addInput(Long acc, Row input) {
      long s = acc;
      for (int i = 0; i < input.getFieldCount(); i++) {
        Long v = input.getInt64(i);
        if (v != null) {
          s += v;
        }
      }
      return s;
    }

    @Override
    public Long mergeAccumulators(Iterable<Long> accs) {
      long s = 0L;
      for (Long a : accs) {
        s += a;
      }
      return s;
    }

    @Override
    public Long extractOutput(Long acc) {
      return acc;
    }
  }

  private static <T> List<T> nonRandomAccessList(List<T> delegate) {
    return new AbstractSequentialList<T>() {
      @Override
      public ListIterator<T> listIterator(int index) {
        return delegate.listIterator(index);
      }

      @Override
      public int size() {
        return delegate.size();
      }
    };
  }

  private static SchemaAggregateFn.Inner singleOutputFn(
      Schema inSchema, Object outputValue, Field outputField) {
    return SchemaAggregateFn.create()
        .aggregateFields(
            FieldAccessDescriptor.withFieldNames("k"),
            false,
            new ConstantOutputFn<>(outputValue),
            outputField)
        .withSchema(inSchema);
  }

  @Test
  public void testAggregateFieldsKeepsAutoValueImmutable() {
    SchemaAggregateFn.Inner base =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("x"), false, Sum.ofLongs(), "sumX");
    SchemaAggregateFn.Inner branchA =
        base.aggregateFields(
            FieldAccessDescriptor.withFieldNames("y"), false, Sum.ofLongs(), "sumY");
    SchemaAggregateFn.Inner branchB =
        base.aggregateFields(
                FieldAccessDescriptor.withFieldNames("x"), false, Max.ofLongs(), "maxX")
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("y"), false, Sum.ofLongs(), "sumY");
    assertEquals(1, base.getFieldAggregations().size());
    assertEquals(2, branchA.getFieldAggregations().size());
    assertEquals(3, branchB.getFieldAggregations().size());
  }

  @Test
  public void testDirectTopLevelAggregationsAndCoderLifecycle() throws Exception {
    Schema inputSchema = Schema.builder().addInt64Field("x").addInt64Field("y").build();

    // All top-level fields (including duplicate "x" across sumX/maxX) use directFieldIndices.
    SchemaAggregateFn.Inner fn =
        SerializableUtils.clone(
            SchemaAggregateFn.create()
                .aggregateFields(
                    FieldAccessDescriptor.withFieldNames("x"), false, Sum.ofLongs(), "sumX")
                .aggregateFields(
                    FieldAccessDescriptor.withFieldNames("x"), false, Max.ofLongs(), "maxX")
                .aggregateFields(
                    FieldAccessDescriptor.withFieldNames("y"), false, Sum.ofLongs(), "sumY")
                .withSchema(inputSchema));

    Object[] acc1 = fn.createAccumulator();
    fn.addInput(acc1, Row.withSchema(inputSchema).addValues(3L, 1L).build());
    fn.addInput(acc1, Row.withSchema(inputSchema).addValues(9L, 4L).build());
    Object[] acc2 = fn.createAccumulator();
    fn.addInput(acc2, Row.withSchema(inputSchema).addValues(6L, 5L).build());

    Coder<Object[]> accCoder =
        fn.getAccumulatorCoder(CoderRegistry.createDefault(), SchemaCoder.of(inputSchema));
    Object[] decodedAcc1 = CoderUtils.clone(accCoder, acc1);
    Object[] merged = fn.mergeAccumulators(Arrays.asList(decodedAcc1, acc2));
    assertSame(decodedAcc1, merged);
    Row out = fn.extractOutput(fn.compact(merged));
    assertEquals(Long.valueOf(18L), out.getInt64("sumX"));
    assertEquals(Long.valueOf(9L), out.getInt64("maxX"));
    assertEquals(Long.valueOf(10L), out.getInt64("sumY"));

    // Empty merge returns fresh accumulator.
    Object[] emptyMerged = fn.mergeAccumulators(Collections.emptyList());
    assertEquals(Long.valueOf(0L), fn.extractOutput(emptyMerged).getInt64("sumX"));
  }

  @Test
  public void testCompactDelegatesAndWritesBackReplacedAccumulator() {
    Schema inputSchema = Schema.builder().addInt64Field("x").addInt64Field("y").build();
    AtomicInteger compactCalls = new AtomicInteger();

    CombineFn<Long, List<Long>, Long> compactingSum =
        new CombineFn<Long, List<Long>, Long>() {
          @Override
          public List<Long> createAccumulator() {
            return new ArrayList<>();
          }

          @Override
          public List<Long> addInput(List<Long> acc, Long input) {
            acc.add(input);
            return acc;
          }

          @Override
          public List<Long> mergeAccumulators(Iterable<List<Long>> accs) {
            List<Long> merged = new ArrayList<>();
            for (List<Long> a : accs) {
              merged.addAll(a);
            }
            return merged;
          }

          @Override
          public List<Long> compact(List<Long> acc) {
            compactCalls.incrementAndGet();
            long sum = 0L;
            for (Long v : acc) {
              sum += v;
            }
            return new ArrayList<>(Collections.singletonList(sum));
          }

          @Override
          public Long extractOutput(List<Long> acc) {
            long sum = 0L;
            for (Long v : acc) {
              sum += v;
            }
            return sum;
          }
        };

    SchemaAggregateFn.Inner fn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("x"),
                false,
                compactingSum,
                Field.of("sumX", FieldType.INT64))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("y"), false, Sum.ofLongs(), "sumY")
            .withSchema(inputSchema);

    Object[] acc = fn.createAccumulator();
    fn.addInput(acc, Row.withSchema(inputSchema).addValues(4L, 10L).build());
    fn.addInput(acc, Row.withSchema(inputSchema).addValues(6L, 20L).build());
    Object beforeSlot0 = acc[0];
    Object beforeSlot1 = acc[1];

    Object[] compacted = fn.compact(acc);
    assertSame(acc, compacted);
    assertEquals(1, compactCalls.get());
    assertNotSame(beforeSlot0, compacted[0]);
    assertEquals(Collections.singletonList(10L), compacted[0]);
    assertSame(beforeSlot1, compacted[1]);

    Row out = fn.extractOutput(compacted);
    assertEquals(Long.valueOf(10L), out.getInt64("sumX"));
    assertEquals(Long.valueOf(30L), out.getInt64("sumY"));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testCoderPlaceholderFailsFast() {
    Schema inputSchema = Schema.builder().addInt64Field("x").build();
    SchemaAggregateFn.Inner fn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("x"), false, Sum.ofLongs(), "sumX")
            .withSchema(inputSchema);
    Row sampleRow = Row.withSchema(inputSchema).addValues(1L).build();
    assertThrows(
        UnsupportedOperationException.class,
        () -> fn.getComposedCombineFn().addInput(fn.createAccumulator(), sampleRow));
  }

  @Test
  public void testMixedExtractorReuseSingleAndMultiCacheSlots() {
    Schema nested = Schema.builder().addInt64Field("v").addInt64Field("w").build();
    Schema root = Schema.builder().addInt64Field("top").addRowField("n", nested).build();

    // 1 reused nested path (cacheCount == 1) + 1 uncached top-level field.
    SchemaAggregateFn.Inner singleCache =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("top"), false, Sum.ofLongs(), "sumTop")
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("n.v"), false, Sum.ofLongs(), "sumV")
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("n.v"), false, Max.ofLongs(), "maxV")
            .withSchema(root);

    Object[] acc1 = singleCache.createAccumulator();
    singleCache.addInput(
        acc1,
        Row.withSchema(root)
            .addValues(1L, Row.withSchema(nested).addValues(10L, 2L).build())
            .build());
    singleCache.addInput(
        acc1,
        Row.withSchema(root)
            .addValues(2L, Row.withSchema(nested).addValues(30L, 4L).build())
            .build());
    Row out1 = singleCache.extractOutput(acc1);
    assertEquals(Long.valueOf(3L), out1.getInt64("sumTop"));
    assertEquals(Long.valueOf(40L), out1.getInt64("sumV"));
    assertEquals(Long.valueOf(30L), out1.getInt64("maxV"));

    // 2 reused nested paths (cacheCount == 2).
    SchemaAggregateFn.Inner multiCache =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("n.v"), false, Sum.ofLongs(), "sumV")
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("n.v"), false, Min.ofLongs(), "minV")
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("n.w"), false, Sum.ofLongs(), "sumW")
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("n.w"), false, Max.ofLongs(), "maxW")
            .withSchema(root);

    Object[] acc2 = multiCache.createAccumulator();
    multiCache.addInput(
        acc2,
        Row.withSchema(root)
            .addValues(0L, Row.withSchema(nested).addValues(10L, 5L).build())
            .build());
    multiCache.addInput(
        acc2,
        Row.withSchema(root)
            .addValues(0L, Row.withSchema(nested).addValues(2L, 9L).build())
            .build());
    Row out2 = multiCache.extractOutput(acc2);
    assertEquals(Long.valueOf(12L), out2.getInt64("sumV"));
    assertEquals(Long.valueOf(2L), out2.getInt64("minV"));
    assertEquals(Long.valueOf(14L), out2.getInt64("sumW"));
    assertEquals(Long.valueOf(9L), out2.getInt64("maxW"));
  }

  @Test
  public void testExtractionKeyRespectsNestedFieldOrder() {
    Schema subA = Schema.builder().addInt64Field("x").build();
    Schema subB = Schema.builder().addInt64Field("y").build();
    Schema root =
        Schema.builder()
            .addInt64Field("p")
            .addInt64Field("q")
            .addRowField("a", subA)
            .addRowField("b", subB)
            .build();

    // FieldAccessDescriptor.equals ignores nestedFieldsAccessed insertion order, so ExtractionKey
    // distinguishes them via inputSubSchema.
    FieldAccessDescriptor abNested =
        FieldAccessDescriptor.withFieldNames("a.x", "b.y").resolve(root);
    FieldAccessDescriptor baNested =
        FieldAccessDescriptor.withFieldNames("b.y", "a.x").resolve(root);
    assertEquals(abNested, baNested);
    Schema abSubSchema = SelectHelpers.getOutputSchema(root, abNested);
    Schema baSubSchema = SelectHelpers.getOutputSchema(root, baNested);
    assertNotEquals(
        new SchemaAggregateFn.Inner.ExtractionKey(abNested, false, abSubSchema),
        new SchemaAggregateFn.Inner.ExtractionKey(baNested, false, baSubSchema));

    CombineFn<Row, Long, Long> firstFieldValue =
        new CombineFn<Row, Long, Long>() {
          @Override
          public Long createAccumulator() {
            return 0L;
          }

          @Override
          public Long addInput(Long acc, Row input) {
            return input.getInt64(0);
          }

          @Override
          public Long mergeAccumulators(Iterable<Long> accs) {
            return accs.iterator().next();
          }

          @Override
          public Long extractOutput(Long acc) {
            return acc;
          }
        };

    SchemaAggregateFn.Inner fn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("p", "q"), false, firstFieldValue, "pqFirst")
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("q", "p"), false, firstFieldValue, "qpFirst")
            .withSchema(root);

    Row row =
        Row.withSchema(root)
            .addValues(
                11L,
                22L,
                Row.withSchema(subA).addValues(1L).build(),
                Row.withSchema(subB).addValues(2L).build())
            .build();
    Object[] acc = fn.createAccumulator();
    fn.addInput(acc, row);
    Row out = fn.extractOutput(acc);
    assertEquals(Long.valueOf(11L), out.getInt64("pqFirst"));
    assertEquals(Long.valueOf(22L), out.getInt64("qpFirst"));
  }

  @Test
  public void testDirectPathDeepNestedNullAndLogicalUnwrapChain() {
    Schema s5 = Schema.builder().addNullableField("v", FieldType.INT64).build();
    Schema s4 =
        Schema.builder()
            .addNullableField("l5", FieldType.row(s5))
            .addNullableField("leaf5", FieldType.INT64)
            .build();
    Schema s3 = Schema.builder().addNullableField("l4", FieldType.row(s4)).build();
    Schema s2 = Schema.builder().addNullableField("l3", FieldType.row(s3)).build();
    Schema s1 = Schema.builder().addNullableField("l2", FieldType.row(s2)).build();
    NullableDateWrapperLogicalType wrappedDate = new NullableDateWrapperLogicalType();
    Schema rootSchema =
        Schema.builder()
            .addNullableField("l1", FieldType.row(s1))
            .addNullableField("wrapped", FieldType.logicalType(wrappedDate))
            .addInt64Field("plain")
            .build();

    SchemaAggregateFn.Inner fn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("l1.l2.l3.l4.l5.v"),
                false,
                new LastValueFn<Long>(),
                Field.nullable("deep6", FieldType.INT64))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("l1.l2.l3.l4.leaf5"),
                false,
                new LastValueFn<Long>(),
                Field.nullable("deep5", FieldType.INT64))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("wrapped"),
                true,
                new LastValueFn<Long>(),
                Field.nullable("unwrappedEpoch", FieldType.INT64))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("plain"),
                true,
                Sum.ofLongs(),
                Field.of("plainSum", FieldType.INT64))
            .withSchema(rootSchema);

    LocalDate d = LocalDate.of(2026, 7, 4);
    Row fullRow =
        Row.attachValues(
            rootSchema,
            Row.attachValues(
                s1,
                Row.attachValues(
                    s2,
                    Row.attachValues(s3, Row.attachValues(s4, Row.attachValues(s5, 42L), 24L)))),
            d.toString(),
            10L);
    Object[] acc = fn.createAccumulator();
    fn.addInput(acc, fullRow);
    Row out = fn.extractOutput(acc);
    assertEquals(Long.valueOf(42L), out.getInt64("deep6"));
    assertEquals(Long.valueOf(24L), out.getInt64("deep5"));
    assertEquals(Long.valueOf(d.toEpochDay()), out.getInt64("unwrappedEpoch"));
    assertEquals(Long.valueOf(10L), out.getInt64("plainSum"));

    // Null intermediate row and null logical value.
    Object[] nullAcc = fn.createAccumulator();
    fn.addInput(nullAcc, Row.attachValues(rootSchema, null, null, 3L));
    Row nullOut = fn.extractOutput(nullAcc);
    assertNull(nullOut.getInt64("deep6"));
    assertNull(nullOut.getInt64("unwrappedEpoch"));
    assertEquals(Long.valueOf(3L), nullOut.getInt64("plainSum"));

    // Logical type whose toBaseType returns null mid-chain.
    Object[] nullBaseAcc = fn.createAccumulator();
    fn.addInput(nullBaseAcc, Row.attachValues(rootSchema, null, "NULL_BASE", 1L));
    assertNull(fn.extractOutput(nullBaseAcc).getInt64("unwrappedEpoch"));
  }

  @Test
  public void testSelectorSingleMultiAndMapQualifierExtractors() {
    Schema itemSchema = Schema.builder().addInt64Field("v").build();
    Schema wrappedDateSchema = Schema.builder().addLogicalTypeField("d", new Date()).build();
    Schema inputSchema =
        Schema.builder()
            .addInt64Field("a")
            .addInt64Field("b")
            .addArrayField("items", FieldType.row(itemSchema))
            .addMapField("itemMap", FieldType.STRING, FieldType.row(itemSchema))
            .addRowField("wrapDate", wrappedDateSchema)
            .build();

    CombineFn<Map<String, Long>, Long, Long> sumMapValues =
        new CombineFn<Map<String, Long>, Long, Long>() {
          @Override
          public Long createAccumulator() {
            return 0L;
          }

          @Override
          public Long addInput(Long acc, Map<String, Long> input) {
            long s = acc;
            for (Long v : input.values()) {
              s += v;
            }
            return s;
          }

          @Override
          public Long mergeAccumulators(Iterable<Long> accs) {
            long s = 0L;
            for (Long a : accs) {
              s += a;
            }
            return s;
          }

          @Override
          public Long extractOutput(Long acc) {
            return acc;
          }
        };

    SchemaAggregateFn.Inner fn =
        SchemaAggregateFn.create()
            // Array nested qualifier -> SelectorSingleExtractor without flattening.
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("items.v"),
                false,
                new SumLongListFn(),
                Field.of("itemsSum", FieldType.INT64))
            // Map nested qualifier -> SelectorSingleExtractor without flattening.
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("itemMap.v"),
                false,
                sumMapValues,
                Field.of("mapSum", FieldType.INT64))
            // Single-field nested ROW -> SelectorSingleExtractor with flattening + unwrapChain.
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("wrapDate"),
                true,
                new LastValueFn<Long>(),
                Field.nullable("flatEpoch", FieldType.INT64))
            // Multi-field descriptor -> SelectorMultiExtractor.
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("a", "b"),
                false,
                new SumRowFieldsFn(),
                Field.of("abSum", FieldType.INT64))
            .withSchema(inputSchema);

    LocalDate d = LocalDate.of(2026, 3, 15);
    Row row =
        Row.withSchema(inputSchema)
            .addValues(
                4L,
                6L,
                Arrays.asList(
                    Row.withSchema(itemSchema).addValues(10L).build(),
                    Row.withSchema(itemSchema).addValues(20L).build()),
                Collections.singletonMap("k1", Row.withSchema(itemSchema).addValues(15L).build()),
                Row.withSchema(wrappedDateSchema).addValues(d).build())
            .build();
    Object[] acc = fn.createAccumulator();
    fn.addInput(acc, row);
    Row out = fn.extractOutput(acc);
    assertEquals(Long.valueOf(30L), out.getInt64("itemsSum"));
    assertEquals(Long.valueOf(15L), out.getInt64("mapSum"));
    assertEquals(Long.valueOf(d.toEpochDay()), out.getInt64("flatEpoch"));
    assertEquals(Long.valueOf(10L), out.getInt64("abSum"));

    // FieldAccessDescriptor.withAllFields() routes through SelectorMultiExtractor.
    Schema singleSchema = Schema.builder().addInt64Field("only").build();
    SchemaAggregateFn.Inner allFn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withAllFields(),
                false,
                new SumRowFieldsFn(),
                Field.of("onlySum", FieldType.INT64))
            .withSchema(singleSchema);
    Object[] allAcc = allFn.createAccumulator();
    allFn.addInput(allAcc, Row.withSchema(singleSchema).addValues(7L).build());
    assertEquals(Long.valueOf(7L), allFn.extractOutput(allAcc).getInt64("onlySum"));
  }

  @Test
  public void testFastOutputCoercionsAndValidation() {
    Schema inSchema = Schema.builder().addInt32Field("k").build();
    Schema nestedSchema = Schema.builder().addStringField("s").build();
    Row nestedRow = Row.withSchema(nestedSchema).addValues("n").build();
    Instant inst = Instant.ofEpochMilli(1000L);
    DateTime dt = new DateTime(2000L);
    LocalDate dateVal = LocalDate.of(2026, 1, 2);
    byte[] rawBytes = "abc".getBytes(StandardCharsets.UTF_8);
    ByteBuffer offsetHeapBuf = ByteBuffer.wrap("__xyz__".getBytes(StandardCharsets.UTF_8), 2, 3);
    ByteBuffer readOnlyBuf =
        ByteBuffer.wrap("ro!".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer();
    Set<String> nonListIterable = new LinkedHashSet<>(Arrays.asList("p", "q"));
    List<String> seqList = nonRandomAccessList(Arrays.asList("s1", "s2"));

    SchemaAggregateFn.Inner fn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>((byte) 1),
                Field.of("fByte", FieldType.BYTE))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>((short) 2),
                Field.of("fInt16", FieldType.INT16))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(3),
                Field.of("fInt32", FieldType.INT32))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(4L),
                Field.of("fInt64", FieldType.INT64))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(1.5f),
                Field.of("fFloat", FieldType.FLOAT))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(2.5d),
                Field.of("fDouble", FieldType.DOUBLE))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(true),
                Field.of("fBool", FieldType.BOOLEAN))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>("hi"),
                Field.of("fStr", FieldType.STRING))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(BigDecimal.TEN),
                Field.of("fDec", FieldType.DECIMAL))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(nestedRow),
                Field.of("fRow", FieldType.row(nestedSchema)))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(dateVal),
                Field.of("fLogical", FieldType.logicalType(new Date())))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(inst),
                Field.of("fInst", FieldType.DATETIME))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(dt),
                Field.of("fDt", FieldType.DATETIME))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(rawBytes),
                Field.of("fBytes", FieldType.BYTES))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(offsetHeapBuf),
                Field.of("fBufOffset", FieldType.BYTES))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(readOnlyBuf),
                Field.of("fBufReadOnly", FieldType.BYTES))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(Arrays.asList("a", "b")),
                Field.of("fList", FieldType.array(FieldType.STRING)))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(seqList),
                Field.of("fSeqList", FieldType.array(FieldType.STRING)))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(nonListIterable),
                Field.of("fSetAsArr", FieldType.array(FieldType.STRING)))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(Arrays.asList("a", null)),
                Field.of("fNullableElemArr", FieldType.array(FieldType.STRING.withNullable(true))))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<String>(null),
                Field.nullable("fNull", FieldType.STRING))
            .withSchema(inSchema);

    Row out = fn.extractOutput(fn.createAccumulator());
    assertEquals(Byte.valueOf((byte) 1), out.getByte("fByte"));
    assertEquals(Short.valueOf((short) 2), out.getInt16("fInt16"));
    assertEquals(Integer.valueOf(3), out.getInt32("fInt32"));
    assertEquals(Long.valueOf(4L), out.getInt64("fInt64"));
    assertEquals(Float.valueOf(1.5f), out.getFloat("fFloat"));
    assertEquals(Double.valueOf(2.5d), out.getDouble("fDouble"));
    assertEquals(Boolean.TRUE, out.getBoolean("fBool"));
    assertEquals("hi", out.getString("fStr"));
    assertEquals(BigDecimal.TEN, out.getDecimal("fDec"));
    assertEquals(nestedRow, out.getRow("fRow"));
    assertEquals(dateVal, out.getLogicalTypeValue("fLogical", LocalDate.class));
    assertEquals(inst, out.getDateTime("fInst").toInstant());
    assertEquals(dt.toInstant(), out.getDateTime("fDt").toInstant());
    assertArrayEquals(rawBytes, out.getBytes("fBytes"));
    assertArrayEquals("xyz".getBytes(StandardCharsets.UTF_8), out.getBytes("fBufOffset"));
    assertArrayEquals("ro!".getBytes(StandardCharsets.UTF_8), out.getBytes("fBufReadOnly"));
    assertEquals(Arrays.asList("a", "b"), new ArrayList<>(out.getArray("fList")));
    assertEquals(Arrays.asList("s1", "s2"), new ArrayList<>(out.getArray("fSeqList")));
    assertEquals(Arrays.asList("p", "q"), new ArrayList<>(out.getArray("fSetAsArr")));
    assertEquals(Arrays.asList("a", null), new ArrayList<>(out.getArray("fNullableElemArr")));
    assertNull(out.getString("fNull"));

    // Non-nullable null output throws IllegalArgumentException.
    SchemaAggregateFn.Inner nonNullFail =
        singleOutputFn(inSchema, null, Field.of("req", FieldType.STRING));
    assertThrows(
        IllegalArgumentException.class,
        () -> nonNullFail.extractOutput(nonNullFail.createAccumulator()));

    // Non-nullable array element with null throws IllegalArgumentException.
    SchemaAggregateFn.Inner nullElemFail =
        singleOutputFn(
            inSchema,
            Arrays.asList("ok", null),
            Field.of("arr", FieldType.array(FieldType.STRING)));
    assertThrows(
        IllegalArgumentException.class,
        () -> nullElemFail.extractOutput(nullElemFail.createAccumulator()));
  }

  @Test
  public void testFastOutputDefensivelyCopiesMutableAccumulatorList() {
    Schema inSchema = Schema.builder().addStringField("v").build();
    SchemaAggregateFn.Inner fn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("v"),
                false,
                Sample.anyCombineFn(10),
                Field.of("samples", FieldType.array(FieldType.STRING)))
            .withSchema(inSchema);

    Object[] acc = fn.createAccumulator();
    fn.addInput(acc, Row.withSchema(inSchema).addValues("a").build());
    Row pane1 = fn.extractOutput(acc);
    assertEquals(Collections.singletonList("a"), new ArrayList<>(pane1.getArray("samples")));

    // Mutating the live accumulator afterwards (as in accumulating streaming panes) must not
    // mutate previously emitted Rows.
    fn.addInput(acc, Row.withSchema(inSchema).addValues("b").build());
    assertEquals(Collections.singletonList("a"), new ArrayList<>(pane1.getArray("samples")));
    Row pane2 = fn.extractOutput(acc);
    assertEquals(Arrays.asList("a", "b"), new ArrayList<>(pane2.getArray("samples")));
  }

  @Test
  public void testFastOutputRejectsWrongRuntimeTypes() {
    Schema inSchema = Schema.builder().addInt32Field("k").build();

    // Wrong DIRECT type: Long returned for INT32 output field.
    SchemaAggregateFn.Inner wrongDirect =
        singleOutputFn(inSchema, 10L, Field.of("badInt", FieldType.INT32));
    assertThrows(
        ClassCastException.class, () -> wrongDirect.extractOutput(wrongDirect.createAccumulator()));

    // Wrong BYTES type: String returned for BYTES output field.
    SchemaAggregateFn.Inner wrongBytes =
        singleOutputFn(inSchema, "not-bytes", Field.of("badBytes", FieldType.BYTES));
    assertThrows(
        ClassCastException.class, () -> wrongBytes.extractOutput(wrongBytes.createAccumulator()));

    // Wrong ARRAY element type: List<Long> returned for ARRAY<INT32> output field.
    SchemaAggregateFn.Inner wrongArrayElem =
        singleOutputFn(
            inSchema,
            Collections.singletonList(10L),
            Field.of("badArr", FieldType.array(FieldType.INT32)));
    assertThrows(
        ClassCastException.class,
        () -> wrongArrayElem.extractOutput(wrongArrayElem.createAccumulator()));

    // Non-Collection Iterable for ARRAY output matches Row.Builder by throwing ClassCastException.
    Iterable<String> bareIterable = () -> Collections.singletonList("x").iterator();
    SchemaAggregateFn.Inner nonCollectionArr =
        singleOutputFn(
            inSchema, bareIterable, Field.of("badIter", FieldType.array(FieldType.STRING)));
    assertThrows(
        ClassCastException.class,
        () -> nonCollectionArr.extractOutput(nonCollectionArr.createAccumulator()));
  }

  @Test
  public void testFullRowBuilderFallbackOutputTypesIndependently() {
    Schema inSchema = Schema.builder().addInt32Field("k").build();
    Schema rowElem = Schema.builder().addStringField("s").build();
    LocalDate d = LocalDate.of(2026, 1, 2);
    Map<String, Integer> mapVal = Collections.singletonMap("a", 1);

    // Each fallback type is verified independently so no earlier field masks a later one.
    Row mapOut =
        singleOutputFn(
                inSchema,
                mapVal,
                Field.of("fMap", FieldType.map(FieldType.STRING, FieldType.INT32)))
            .extractOutput(new Object[] {0});
    assertEquals(mapVal, mapOut.getMap("fMap"));

    Row iterOut =
        singleOutputFn(
                inSchema,
                Collections.singletonList("x"),
                Field.of("fIter", FieldType.iterable(FieldType.STRING)))
            .extractOutput(new Object[] {0});
    assertEquals("x", iterOut.getIterable("fIter").iterator().next());

    // ARRAY<DATETIME> with uncoerced Joda DateTime proves Row.Builder coercion ran.
    DateTime dt = new DateTime(10L);
    Row arrDtOut =
        singleOutputFn(
                inSchema,
                Collections.singletonList(dt),
                Field.of("fArrDt", FieldType.array(FieldType.DATETIME)))
            .extractOutput(new Object[] {0});
    assertEquals(
        Collections.singletonList(dt.toInstant()), new ArrayList<>(arrDtOut.getArray("fArrDt")));

    // ARRAY<BYTES> with uncoerced ByteBuffer proves Row.Builder coercion ran.
    byte[] raw = new byte[] {1, 2};
    Row arrBytesOut =
        singleOutputFn(
                inSchema,
                Collections.singletonList(ByteBuffer.wrap(raw)),
                Field.of("fArrBytes", FieldType.array(FieldType.BYTES)))
            .extractOutput(new Object[] {0});
    assertArrayEquals(raw, (byte[]) arrBytesOut.getArray("fArrBytes").iterator().next());

    Row nested = Row.withSchema(rowElem).addValues("r").build();
    Row arrRowOut =
        singleOutputFn(
                inSchema,
                Collections.singletonList(nested),
                Field.of("fArrRow", FieldType.array(FieldType.row(rowElem))))
            .extractOutput(new Object[] {0});
    assertEquals(Collections.singletonList(nested), new ArrayList<>(arrRowOut.getArray("fArrRow")));

    Row arrLogicalOut =
        singleOutputFn(
                inSchema,
                Collections.singletonList(d),
                Field.of("fArrLogical", FieldType.array(FieldType.logicalType(new Date()))))
            .extractOutput(new Object[] {0});
    assertEquals(
        Collections.singletonList(d), new ArrayList<>(arrLogicalOut.getArray("fArrLogical")));

    Row arrArrOut =
        singleOutputFn(
                inSchema,
                Collections.singletonList(Collections.singletonList("z")),
                Field.of("fArrArr", FieldType.array(FieldType.array(FieldType.STRING))))
            .extractOutput(new Object[] {0});
    assertEquals(
        Collections.singletonList(Collections.singletonList("z")),
        new ArrayList<>(arrArrOut.getArray("fArrArr")));

    Row arrMapOut =
        singleOutputFn(
                inSchema,
                Collections.singletonList(mapVal),
                Field.of(
                    "fArrMap", FieldType.array(FieldType.map(FieldType.STRING, FieldType.INT32))))
            .extractOutput(new Object[] {0});
    assertEquals(Collections.singletonList(mapVal), new ArrayList<>(arrMapOut.getArray("fArrMap")));

    // Sibling BYTES fields with offset/read-only ByteBuffers behave identically under fallback.
    ByteBuffer offsetBuf = ByteBuffer.wrap("__xyz__".getBytes(StandardCharsets.UTF_8), 2, 3);
    ByteBuffer readOnlyBuf =
        ByteBuffer.wrap("ro!".getBytes(StandardCharsets.UTF_8)).asReadOnlyBuffer();
    SchemaAggregateFn.Inner mixedBytesFallback =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(mapVal),
                Field.of("fMap", FieldType.map(FieldType.STRING, FieldType.INT32)))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(offsetBuf),
                Field.of("fBufOffset", FieldType.BYTES))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(readOnlyBuf),
                Field.of("fBufReadOnly", FieldType.BYTES))
            .withSchema(inSchema);
    Row mixedOut = mixedBytesFallback.extractOutput(mixedBytesFallback.createAccumulator());
    assertEquals(mapVal, mixedOut.getMap("fMap"));
    assertArrayEquals("xyz".getBytes(StandardCharsets.UTF_8), mixedOut.getBytes("fBufOffset"));
    assertArrayEquals("ro!".getBytes(StandardCharsets.UTF_8), mixedOut.getBytes("fBufReadOnly"));
  }

  @Test
  public void testMergeAccumulatorsSinglePassChunkingAndEmpty() {
    Schema inputSchema = Schema.builder().addInt64Field("x").addInt64Field("y").build();
    SchemaAggregateFn.Inner fn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("x"), false, Sum.ofLongs(), "sumX")
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("y"), false, Max.ofLongs(), "maxY")
            .withSchema(inputSchema);

    // 150 accumulators (> MERGE_CHUNK_SIZE=64) in a non-RandomAccess Iterable counting passes.
    List<Object[]> backing = new ArrayList<>(150);
    long expectedSumX = 0;
    for (int i = 1; i <= 150; i++) {
      Object[] acc = fn.createAccumulator();
      fn.addInput(acc, Row.withSchema(inputSchema).addValues((long) i, (long) (i * 2)).build());
      backing.add(acc);
      expectedSumX += i;
    }

    AtomicInteger iteratorCalls = new AtomicInteger();
    Iterable<Object[]> singlePassIterable =
        new Iterable<Object[]>() {
          @Override
          public Iterator<Object[]> iterator() {
            iteratorCalls.incrementAndGet();
            return backing.iterator();
          }
        };

    Object[] merged = fn.mergeAccumulators(singlePassIterable);
    assertEquals(1, iteratorCalls.get());
    Row out = fn.extractOutput(merged);
    assertEquals(Long.valueOf(expectedSumX), out.getInt64("sumX"));
    assertEquals(Long.valueOf(300L), out.getInt64("maxY"));

    // Empty non-RandomAccess iterable returns fresh accumulator.
    Iterable<Object[]> emptyNonList = Collections::emptyIterator;
    Row emptyOut = fn.extractOutput(fn.mergeAccumulators(emptyNonList));
    assertEquals(Long.valueOf(0L), emptyOut.getInt64("sumX"));

    // Verify 1-, 2-, 3-, 64-, and 65-element non-RandomAccess iterables (covering singleton,
    // pair, and chunk-boundary paths) each take a single iterator pass and produce exact results.
    for (int size : new int[] {1, 2, 3, 64, 65}) {
      List<Object[]> items = new ArrayList<>(size);
      long expectedSum = 0;
      for (int i = 1; i <= size; i++) {
        Object[] acc = fn.createAccumulator();
        fn.addInput(acc, Row.withSchema(inputSchema).addValues((long) i, (long) (i * 3)).build());
        items.add(acc);
        expectedSum += i;
      }
      AtomicInteger calls = new AtomicInteger();
      Iterable<Object[]> nonRa =
          () -> {
            calls.incrementAndGet();
            return items.iterator();
          };
      Object[] result = fn.mergeAccumulators(nonRa);
      assertEquals("size=" + size, 1, calls.get());
      assertSame("size=" + size, items.get(0), result);
      Row mergedRow = fn.extractOutput(result);
      assertEquals("size=" + size, Long.valueOf(expectedSum), mergedRow.getInt64("sumX"));
      assertEquals("size=" + size, Long.valueOf(size * 3L), mergedRow.getInt64("maxY"));
    }

    // Singleton non-RandomAccess merge still invokes the underlying CombineFn.mergeAccumulators.
    AtomicInteger singletonMergeCalls = new AtomicInteger();
    SchemaAggregateFn.Inner countingFn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("x"),
                false,
                new CombineFn<Long, Long, Long>() {
                  @Override
                  public Long createAccumulator() {
                    return 0L;
                  }

                  @Override
                  public Long addInput(Long acc, Long input) {
                    return acc + input;
                  }

                  @Override
                  public Long mergeAccumulators(Iterable<Long> accs) {
                    singletonMergeCalls.incrementAndGet();
                    long s = 0L;
                    for (Long a : accs) {
                      s += a;
                    }
                    return s;
                  }

                  @Override
                  public Long extractOutput(Long acc) {
                    return acc;
                  }
                },
                Field.of("sumX", FieldType.INT64))
            .withSchema(inputSchema);
    Object[] singleAcc = countingFn.createAccumulator();
    countingFn.addInput(singleAcc, Row.withSchema(inputSchema).addValues(11L, 0L).build());
    Iterable<Object[]> singleNonRa = () -> Collections.singletonList(singleAcc).iterator();
    Row singleOut = countingFn.extractOutput(countingFn.mergeAccumulators(singleNonRa));
    assertEquals(1, singletonMergeCalls.get());
    assertEquals(Long.valueOf(11L), singleOut.getInt64("sumX"));
  }

  @Test
  public void testNullInputRowHandledByDirectAndMixedExtractors() {
    Schema nestedSchema = Schema.builder().addNullableField("n", FieldType.INT64).build();
    Schema inputSchema =
        Schema.builder()
            .addNullableField("a", FieldType.INT64)
            .addNullableField("nested", FieldType.row(nestedSchema))
            .build();

    // All top-level fields -> addInputDirect path.
    SchemaAggregateFn.Inner directFn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("a"),
                false,
                new LastValueFn<Long>(),
                Field.nullable("lastA", FieldType.INT64))
            .withSchema(inputSchema);
    Object[] directAcc = directFn.createAccumulator();
    directFn.addInput(directAcc, Row.withSchema(inputSchema).addValues(5L, null).build());
    directFn.addInput(directAcc, null);
    assertNull(directFn.extractOutput(directAcc).getInt64("lastA"));

    // Mixed top-level + nested path -> DirectTopLevelExtractor + DirectPathExtractor.
    SchemaAggregateFn.Inner mixedFn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("a"),
                false,
                new LastValueFn<Long>(),
                Field.nullable("lastA", FieldType.INT64))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("nested.n"),
                false,
                new LastValueFn<Long>(),
                Field.nullable("lastN", FieldType.INT64))
            .withSchema(inputSchema);
    Object[] mixedAcc = mixedFn.createAccumulator();
    mixedFn.addInput(
        mixedAcc,
        Row.withSchema(inputSchema)
            .addValues(7L, Row.withSchema(nestedSchema).addValues(9L).build())
            .build());
    mixedFn.addInput(mixedAcc, null);
    Row mixedOut = mixedFn.extractOutput(mixedAcc);
    assertNull(mixedOut.getInt64("lastA"));
    assertNull(mixedOut.getInt64("lastN"));
  }

  private static List<Boolean> collectExpandedGbkFewKeys(
      Schema schema, Group.CombineFieldsByFields<Row> groupTransform) {
    Pipeline p = Pipeline.create();
    p.apply(Create.empty(SchemaCoder.of(schema))).setRowSchema(schema).apply(groupTransform);
    List<Boolean> fewKeysFlags = new ArrayList<>();
    p.traverseTopologically(
        new Pipeline.PipelineVisitor.Defaults() {
          @Override
          public void visitPrimitiveTransform(TransformHierarchy.Node node) {
            if (node.getTransform() instanceof GroupByKey) {
              fewKeysFlags.add(((GroupByKey<?, ?>) node.getTransform()).fewKeys());
            }
          }
        });
    return fewKeysFlags;
  }

  @Test
  public void testGroupGetCombineTransformPropagatesFewKeysWithAndWithoutFanout() {
    Schema schema = Schema.builder().addStringField("k").addInt64Field("v").build();
    Group.CombineFieldsByFields<Row> base =
        Group.<Row>byFieldNames("k").aggregateField("v", Sum.ofLongs(), "total");

    // Default precombining is true (fewKeys = true).
    PTransform<PCollection<KV<Row, Row>>, PCollection<KV<Row, Row>>> defaultNoFanout =
        base.getCombineTransform(schema);
    assertTrue(defaultNoFanout instanceof Combine.PerKey);
    assertEquals(Collections.singletonList(true), collectExpandedGbkFewKeys(schema, base));

    // Explicitly disabling precombining propagates fewKeys = false without fanout.
    Group.CombineFieldsByFields<Row> disabledNoFanout = base.withPrecombining(false);
    assertTrue(disabledNoFanout.getCombineTransform(schema) instanceof Combine.PerKey);
    assertEquals(
        Collections.singletonList(false), collectExpandedGbkFewKeys(schema, disabledNoFanout));

    // Hot-key fanout (constant) honors default precombining (fewKeys = true on both GBKs).
    Group.CombineFieldsByFields<Row> constantFanout = base.withHotKeyFanout(4);
    assertTrue(
        constantFanout.getCombineTransform(schema) instanceof Combine.PerKeyWithHotKeyFanout);
    assertEquals(Arrays.asList(true, true), collectExpandedGbkFewKeys(schema, constantFanout));

    // Hot-key fanout (function) honors withPrecombining(false) (fewKeys = false on both GBKs).
    Group.CombineFieldsByFields<Row> fnFanoutDisabled =
        base.withPrecombining(false).withHotKeyFanout(r -> 4);
    assertTrue(
        fnFanoutDisabled.getCombineTransform(schema) instanceof Combine.PerKeyWithHotKeyFanout);
    assertEquals(Arrays.asList(false, false), collectExpandedGbkFewKeys(schema, fnFanoutDisabled));
  }
}
