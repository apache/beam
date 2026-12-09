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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.schemas.logicaltypes.Date;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.apache.beam.sdk.transforms.Max;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.DateTime;
import org.joda.time.Instant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Runner-less unit tests for {@link SchemaAggregateFn} and {@link Group} combine construction. */
@RunWith(JUnit4.class)
public class SchemaAggregateFnTest {

  private static final class LastValueFn<T>
      extends CombineFn<@Nullable T, List<@Nullable T>, @Nullable T> {
    @Override
    public List<@Nullable T> createAccumulator() {
      return new ArrayList<>(Collections.singletonList((T) null));
    }

    @Override
    public List<@Nullable T> addInput(List<@Nullable T> acc, @Nullable T input) {
      acc.set(0, input);
      return acc;
    }

    @Override
    public List<@Nullable T> mergeAccumulators(Iterable<List<@Nullable T>> accs) {
      List<@Nullable T> merged = createAccumulator();
      for (List<@Nullable T> a : accs) {
        if (a.get(0) != null) {
          merged.set(0, a.get(0));
        }
      }
      return merged;
    }

    @Override
    public @Nullable T extractOutput(List<@Nullable T> acc) {
      return acc.get(0);
    }
  }

  private static final class ConstantOutputFn<OutT>
      extends CombineFn<@Nullable Object, Integer, @Nullable OutT> {
    private final @Nullable OutT output;

    ConstantOutputFn(@Nullable OutT output) {
      this.output = output;
    }

    @Override
    public Integer createAccumulator() {
      return 0;
    }

    @Override
    public Integer addInput(Integer acc, @Nullable Object input) {
      return acc + 1;
    }

    @Override
    public Integer mergeAccumulators(Iterable<Integer> accs) {
      int total = 0;
      for (Integer a : accs) {
        total += a;
      }
      return total;
    }

    @Override
    public @Nullable OutT extractOutput(Integer acc) {
      return output;
    }
  }

  private static final class NullableDateWrapperLogicalType
      implements LogicalType<String, LocalDate> {
    private static final Date INNER = new Date();

    @Override
    public String getIdentifier() {
      return "test:nullable_date_wrapper:v1";
    }

    @Override
    public @Nullable FieldType getArgumentType() {
      return null;
    }

    @Override
    public FieldType getBaseType() {
      return FieldType.logicalType(INNER);
    }

    @Override
    @SuppressWarnings("return")
    public LocalDate toBaseType(String input) {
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

  @Test
  @SuppressWarnings("unchecked")
  public void testDirectTopLevelReuseLifecycleCoderAndImmutability() throws Exception {
    Schema inputSchema = Schema.builder().addInt64Field("x").addInt64Field("y").build();

    // Verify Inner.aggregateFields copies list and keeps base AutoValue immutable.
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

    // Without reuse (hasReuse == false).
    SchemaAggregateFn.Inner noReuse = SerializableUtils.clone(branchA.withSchema(inputSchema));
    Object[] accNoReuse = noReuse.createAccumulator();
    noReuse.addInput(accNoReuse, Row.withSchema(inputSchema).addValues(10L, 2L).build());
    noReuse.addInput(accNoReuse, Row.withSchema(inputSchema).addValues(5L, 8L).build());
    Row outNoReuse = noReuse.extractOutput(noReuse.compact(accNoReuse));
    assertEquals(Long.valueOf(15L), outNoReuse.getInt64("sumX"));
    assertEquals(Long.valueOf(10L), outNoReuse.getInt64("sumY"));

    // With reuse (hasReuse == true: x extracted once for sumX and maxX).
    SchemaAggregateFn.Inner withReuse = SerializableUtils.clone(branchB.withSchema(inputSchema));
    Object[] acc1 = withReuse.createAccumulator();
    withReuse.addInput(acc1, Row.withSchema(inputSchema).addValues(3L, 1L).build());
    withReuse.addInput(acc1, Row.withSchema(inputSchema).addValues(9L, 4L).build());
    Object[] acc2 = withReuse.createAccumulator();
    withReuse.addInput(acc2, Row.withSchema(inputSchema).addValues(6L, 5L).build());

    Coder<Object[]> accCoder =
        withReuse.getAccumulatorCoder(
            CoderRegistry.createDefault(), org.apache.beam.sdk.schemas.SchemaCoder.of(inputSchema));
    Object[] decodedAcc1 = CoderUtils.clone(accCoder, acc1);
    Object[] merged = withReuse.mergeAccumulators(Arrays.asList(decodedAcc1, acc2));
    Row out = withReuse.extractOutput(withReuse.compact(merged));
    assertEquals(Long.valueOf(18L), out.getInt64("sumX"));
    assertEquals(Long.valueOf(9L), out.getInt64("maxX"));
    assertEquals(Long.valueOf(10L), out.getInt64("sumY"));

    // Empty merge returns fresh accumulator.
    Object[] emptyMerged = withReuse.mergeAccumulators(Collections.emptyList());
    assertEquals(Long.valueOf(0L), withReuse.extractOutput(emptyMerged).getInt64("sumX"));

    // CoderPlaceholderExtractFn fails fast if invoked directly.
    Row sampleRow = Row.withSchema(inputSchema).addValues(1L, 1L).build();
    assertThrows(
        UnsupportedOperationException.class,
        () -> withReuse.getComposedCombineFn().addInput(withReuse.createAccumulator(), sampleRow));
  }

  @Test
  public void testDirectPathDeepNestedNullAndLogicalUnwrapChain() {
    // 6-level nesting resizes buf in tryResolveDirectPath on both nested node and leaf (5-level).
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
  public void testSelectorSingleAndMultiExtractors() {
    Schema itemSchema = Schema.builder().addInt64Field("v").build();
    Schema wrappedDateSchema = Schema.builder().addLogicalTypeField("d", new Date()).build();
    Schema inputSchema =
        Schema.builder()
            .addInt64Field("a")
            .addInt64Field("b")
            .addArrayField("items", FieldType.row(itemSchema))
            .addRowField("wrapDate", wrappedDateSchema)
            .build();

    SchemaAggregateFn.Inner fn =
        SchemaAggregateFn.create()
            // Array nested qualifier -> SelectorSingleExtractor without flattening.
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("items.v"),
                false,
                new SumLongListFn(),
                Field.of("itemsSum", FieldType.INT64))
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
                Row.withSchema(wrappedDateSchema).addValues(d).build())
            .build();
    Object[] acc = fn.createAccumulator();
    fn.addInput(acc, row);
    Row out = fn.extractOutput(acc);
    assertEquals(Long.valueOf(30L), out.getInt64("itemsSum"));
    assertEquals(Long.valueOf(d.toEpochDay()), out.getInt64("flatEpoch"));
    assertEquals(Long.valueOf(10L), out.getInt64("abSum"));

    // FieldAccessDescriptor.withAllFields() on single-field schema hits cur.getAllFields().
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
    Instant inst = Instant.ofEpochMilli(1000L);
    DateTime dt = new DateTime(2000L);
    byte[] rawBytes = "abc".getBytes(StandardCharsets.UTF_8);
    ByteBuffer bb = ByteBuffer.wrap("xyz".getBytes(StandardCharsets.UTF_8));
    Set<String> nonListIterable = new LinkedHashSet<>(Arrays.asList("p", "q"));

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
                new ConstantOutputFn<>(Row.withSchema(nestedSchema).addValues("n").build()),
                Field.of("fRow", FieldType.row(nestedSchema)))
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
                new ConstantOutputFn<>(bb),
                Field.of("fBuf", FieldType.BYTES))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(Arrays.asList("a", "b")),
                Field.of("fList", FieldType.array(FieldType.STRING)))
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
    assertEquals(inst, out.getDateTime("fInst").toInstant());
    assertEquals(dt.toInstant(), out.getDateTime("fDt").toInstant());
    assertArrayEquals(rawBytes, out.getBytes("fBytes"));
    assertArrayEquals("xyz".getBytes(StandardCharsets.UTF_8), out.getBytes("fBuf"));
    assertEquals(Arrays.asList("a", "b"), new ArrayList<>(out.getArray("fList")));
    assertEquals(Arrays.asList("p", "q"), new ArrayList<>(out.getArray("fSetAsArr")));
    assertEquals(Arrays.asList("a", null), new ArrayList<>(out.getArray("fNullableElemArr")));
    assertNull(out.getString("fNull"));

    // Non-nullable null output throws IllegalArgumentException.
    SchemaAggregateFn.Inner nonNullFail =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<String>(null),
                Field.of("req", FieldType.STRING))
            .withSchema(inSchema);
    assertThrows(
        IllegalArgumentException.class,
        () -> nonNullFail.extractOutput(nonNullFail.createAccumulator()));

    // Non-nullable array element with null throws IllegalArgumentException.
    SchemaAggregateFn.Inner nullElemFail =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(Arrays.asList("ok", null)),
                Field.of("arr", FieldType.array(FieldType.STRING)))
            .withSchema(inSchema);
    assertThrows(
        IllegalArgumentException.class,
        () -> nullElemFail.extractOutput(nullElemFail.createAccumulator()));
  }

  @Test
  public void testFullRowBuilderFallbackOutputTypes() {
    Schema inSchema = Schema.builder().addInt32Field("k").build();
    Schema rowElem = Schema.builder().addStringField("s").build();
    LocalDate d = LocalDate.of(2026, 1, 2);
    Map<String, Integer> mapVal = Collections.singletonMap("a", 1);

    SchemaAggregateFn.Inner fn =
        SchemaAggregateFn.create()
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(mapVal),
                Field.of("fMap", FieldType.map(FieldType.STRING, FieldType.INT32)))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(d),
                Field.of("fLogical", FieldType.logicalType(new Date())))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(Collections.singletonList("x")),
                Field.of("fIter", FieldType.iterable(FieldType.STRING)))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(Collections.singletonList(Instant.ofEpochMilli(10L))),
                Field.of("fArrDt", FieldType.array(FieldType.DATETIME)))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(Collections.singletonList(new byte[] {1})),
                Field.of("fArrBytes", FieldType.array(FieldType.BYTES)))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(
                    Collections.singletonList(Row.withSchema(rowElem).addValues("r").build())),
                Field.of("fArrRow", FieldType.array(FieldType.row(rowElem))))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(Collections.singletonList(d)),
                Field.of("fArrLogical", FieldType.array(FieldType.logicalType(new Date()))))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(Collections.singletonList(Collections.singletonList("z"))),
                Field.of("fArrArr", FieldType.array(FieldType.array(FieldType.STRING))))
            .aggregateFields(
                FieldAccessDescriptor.withFieldNames("k"),
                false,
                new ConstantOutputFn<>(Collections.singletonList(mapVal)),
                Field.of(
                    "fArrMap", FieldType.array(FieldType.map(FieldType.STRING, FieldType.INT32))))
            .withSchema(inSchema);

    Row out = fn.extractOutput(fn.createAccumulator());
    assertEquals(mapVal, out.getMap("fMap"));
    assertEquals(d, out.getLogicalTypeValue("fLogical", LocalDate.class));
    assertEquals("x", out.getIterable("fIter").iterator().next());
  }

  @Test
  public void testGroupGetCombineTransformFewKeysAndFanout() {
    Schema schema = Schema.builder().addStringField("k").addInt64Field("v").build();
    Group.CombineFieldsByFields<Row> base =
        Group.<Row>byFieldNames("k").aggregateField("v", Sum.ofLongs(), "total");

    assertNotNull(base.getCombineTransform(schema));
    assertNotNull(base.withPrecombining(true).getCombineTransform(schema));
    assertNotNull(base.withHotKeyFanout(4).getCombineTransform(schema));
    assertNotNull(base.withPrecombining(true).withHotKeyFanout(r -> 4).getCombineTransform(schema));
  }
}
