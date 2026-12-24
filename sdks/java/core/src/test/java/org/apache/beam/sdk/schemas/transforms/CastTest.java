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

import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableMap;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.logicaltypes.FixedBytes;
import org.apache.beam.sdk.schemas.logicaltypes.FixedString;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.VariableString;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.UsesSchema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link Cast}. */
@RunWith(JUnit4.class)
@Category(UsesSchema.class)
public class CastTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();
  @Rule public transient ExpectedException expectedException = ExpectedException.none();

  @Test
  @Category(NeedsRunner.class)
  public void testProjection() {
    Schema inputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT16),
            Schema.Field.of("f1", Schema.FieldType.INT32),
            Schema.Field.of("f2", Schema.FieldType.STRING));

    // remove f0 and reorder f1 and f2
    Schema outputSchema =
        Schema.of(
            Schema.Field.of("f2", Schema.FieldType.STRING),
            Schema.Field.of("f1", Schema.FieldType.INT32));

    Row input = Row.withSchema(inputSchema).addValues((short) 1, 2, "3").build();
    Row expected = Row.withSchema(outputSchema).addValues("3", 2).build();

    PCollection<Row> output =
        pipeline
            .apply(Create.of(input).withRowSchema(inputSchema))
            .apply(Cast.widening(outputSchema));

    PAssert.that(output).containsInAnyOrder(expected);

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testTypeWiden() {
    Schema inputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT16),
            Schema.Field.of("f1", Schema.FieldType.INT32));

    Schema outputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT32),
            Schema.Field.of("f1", Schema.FieldType.INT64));

    Row input = Row.withSchema(inputSchema).addValues((short) 1, 2).build();
    Row expected = Row.withSchema(outputSchema).addValues(1, 2L).build();

    PCollection<Row> output =
        pipeline
            .apply(Create.of(input).withRowSchema(inputSchema))
            .apply(Cast.widening(outputSchema));

    PAssert.that(output).containsInAnyOrder(expected);

    pipeline.run();
  }

  @Test
  public void testTypeWidenFail() {
    Schema inputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT16),
            Schema.Field.of("f1", Schema.FieldType.INT64));

    Schema outputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT32),
            Schema.Field.of("f1", Schema.FieldType.INT32));

    expectedException.expect(IllegalArgumentException.class);
    expectedException.expectMessage(containsString("f1: Can't cast 'INT64' to 'INT32'"));

    Cast.widening(outputSchema).verifyCompatibility(inputSchema);
  }

  @Test
  @Category(NeedsRunner.class)
  public void testTypeNarrow() {
    // the same as testTypeWiden, but to casting to the opposite direction

    Schema inputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT32),
            Schema.Field.of("f1", Schema.FieldType.INT64));

    Schema outputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT16),
            Schema.Field.of("f1", Schema.FieldType.INT32));

    Row input = Row.withSchema(inputSchema).addValues(1, 2L).build();
    Row expected = Row.withSchema(outputSchema).addValues((short) 1, 2).build();

    PCollection<Row> output =
        pipeline
            .apply(Create.of(input).withRowSchema(inputSchema))
            .apply(Cast.narrowing(outputSchema));

    PAssert.that(output).containsInAnyOrder(expected);

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testWeakenNullable() {
    Schema inputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT16),
            Schema.Field.of("f1", Schema.FieldType.INT32));

    Schema outputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT32),
            Schema.Field.nullable("f1", Schema.FieldType.INT64));

    Row input = Row.withSchema(inputSchema).addValues((short) 1, 2).build();
    Row expected = Row.withSchema(outputSchema).addValues(1, 2L).build();

    PCollection<Row> output =
        pipeline
            .apply(Create.of(input).withRowSchema(inputSchema))
            .apply(Cast.widening(outputSchema));

    PAssert.that(output).containsInAnyOrder(expected);

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testIgnoreNullable() {
    // the opposite of testWeakenNullable

    Schema inputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT32),
            Schema.Field.nullable("f1", Schema.FieldType.INT64));

    Schema outputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT16),
            Schema.Field.nullable("f1", Schema.FieldType.INT32));

    Row input = Row.withSchema(inputSchema).addValues(1, 2L).build();
    Row expected = Row.withSchema(outputSchema).addValues((short) 1, 2).build();

    PCollection<Row> output =
        pipeline
            .apply(Create.of(input).withRowSchema(inputSchema))
            .apply(Cast.narrowing(outputSchema));

    PAssert.that(output).containsInAnyOrder(expected);

    pipeline.run();
  }

  @Test
  public void testIgnoreNullableFail() {
    // the opposite of testWeakenNullable

    Schema inputSchema = Schema.of(Schema.Field.nullable("f0", Schema.FieldType.INT32));

    Schema outputSchema = Schema.of(Schema.Field.of("f0", Schema.FieldType.INT64));

    expectedException.expect(IllegalArgumentException.class);
    expectedException.expectMessage(
        containsString("f0: Can't cast nullable field to non-nullable field"));

    Cast.widening(outputSchema).verifyCompatibility(inputSchema);
  }

  @Test
  @Category(NeedsRunner.class)
  public void testCastInnerRow() {
    Schema innerInputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT16),
            Schema.Field.of("f1", Schema.FieldType.INT32));

    Schema inputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.row(innerInputSchema)),
            Schema.Field.of("f1", Schema.FieldType.INT32));

    Schema innerOutputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT32),
            Schema.Field.of("f1", Schema.FieldType.INT64));

    Schema outputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.row(innerOutputSchema)),
            Schema.Field.of("f1", Schema.FieldType.INT64));

    Row input =
        Row.withSchema(inputSchema)
            .addValue(Row.withSchema(innerInputSchema).addValues((short) 1, 2).build())
            .addValue(42)
            .build();

    Row expected =
        Row.withSchema(outputSchema)
            .addValue(Row.withSchema(innerOutputSchema).addValues(1, 2L).build())
            .addValue(42L)
            .build();

    PCollection<Row> output =
        pipeline
            .apply(Create.of(input).withRowSchema(inputSchema))
            .apply(Cast.widening(outputSchema));

    PAssert.that(output).containsInAnyOrder(expected);

    pipeline.run();
  }

  @Test
  public void testCastInnerRowFail() {
    Schema innerInputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT16),
            Schema.Field.of("f1", Schema.FieldType.INT64));

    Schema inputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.row(innerInputSchema)),
            Schema.Field.of("f1", Schema.FieldType.INT32));

    Schema innerOutputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT32),
            Schema.Field.of("f1", Schema.FieldType.INT32));

    Schema outputSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.row(innerOutputSchema)),
            Schema.Field.of("f1", Schema.FieldType.INT64));

    expectedException.expect(IllegalArgumentException.class);
    expectedException.expectMessage(containsString("f0.f1: Can't cast 'INT64' to 'INT32'"));

    Cast.widening(outputSchema).verifyCompatibility(inputSchema);
  }

  @Test
  public void testCastArray() {
    Object output =
        Cast.castValue(
            Arrays.asList((short) 1, (short) 2, (short) 3),
            Schema.FieldType.array(Schema.FieldType.INT16),
            Schema.FieldType.array(Schema.FieldType.INT32));

    assertEquals(Arrays.asList(1, 2, 3), output);
  }

  @Test
  public void testCastMap() {
    Object output =
        Cast.castValue(
            ImmutableMap.of((short) 1, 1, (short) 2, 2, (short) 3, 3),
            Schema.FieldType.map(Schema.FieldType.INT16, Schema.FieldType.INT32),
            Schema.FieldType.map(Schema.FieldType.INT32, Schema.FieldType.INT64));

    assertEquals(ImmutableMap.of(1, 1L, 2, 2L, 3, 3L), output);
  }

  @Test
  public void testCastRowPreservesOutputSchemaUuid() {
    Schema inputSchemaA = Schema.of(Schema.Field.of("f0", Schema.FieldType.INT32));
    Schema inputSchemaB = Schema.of(Schema.Field.of("f0", Schema.FieldType.INT32));
    Schema outputSchema = Schema.of(Schema.Field.of("f0", Schema.FieldType.INT32));
    UUID uuidA = UUID.randomUUID();
    UUID uuidB = UUID.randomUUID();
    inputSchemaA.setUUID(uuidA);
    inputSchemaB.setUUID(uuidB);
    outputSchema.setUUID(uuidB);

    Row rowB = Row.withSchema(inputSchemaB).addValue(1).build();
    Row rowA = Row.withSchema(inputSchemaA).addValue(2).build();

    // Populate the cast plan cache with an exact-identity UUID match first, then verify a
    // distinct input UUID still rewraps to outputSchema's UUID.
    Row castB = Cast.castRow(rowB, inputSchemaB, outputSchema);
    assertEquals(uuidB, castB.getSchema().getUUID());

    Row castA = Cast.castRow(rowA, inputSchemaA, outputSchema);
    assertEquals(uuidB, castA.getSchema().getUUID());
    assertEquals(Integer.valueOf(2), castA.getInt32("f0"));
  }

  @Test
  public void testCastRowNarrowingNullThrows() {
    Schema nestedNullable = Schema.of(Schema.Field.nullable("n", Schema.FieldType.INT32));
    Schema nestedNonNull = Schema.of(Schema.Field.of("n", Schema.FieldType.INT32));
    Schema nullableSchema =
        Schema.of(
            Schema.Field.nullable("f0", Schema.FieldType.INT32),
            Schema.Field.of(
                "arr", Schema.FieldType.array(Schema.FieldType.INT32.withNullable(true))),
            Schema.Field.of(
                "map",
                Schema.FieldType.map(
                    Schema.FieldType.STRING.withNullable(true),
                    Schema.FieldType.INT32.withNullable(true))),
            Schema.Field.of("nested", Schema.FieldType.row(nestedNullable)));
    Schema nonNullSchema =
        Schema.of(
            Schema.Field.of("f0", Schema.FieldType.INT32),
            Schema.Field.of("arr", Schema.FieldType.array(Schema.FieldType.INT32)),
            Schema.Field.of(
                "map", Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.INT32)),
            Schema.Field.of("nested", Schema.FieldType.row(nestedNonNull)));

    Row validNested = Row.withSchema(nestedNullable).addValue(5).build();
    Row nullFieldRow =
        Row.withSchema(nullableSchema)
            .addValues(null, Collections.singletonList(1), ImmutableMap.of("k", 1), validNested)
            .build();
    IllegalArgumentException fieldEx =
        assertThrows(
            IllegalArgumentException.class,
            () -> Cast.castRow(nullFieldRow, nullableSchema, nonNullSchema));
    assertTrue(fieldEx.getMessage().contains("f0"));

    Row nullElemRow =
        Row.withSchema(nullableSchema)
            .addValues(1, Collections.singletonList(null), ImmutableMap.of("k", 1), validNested)
            .build();
    IllegalArgumentException elemEx =
        assertThrows(
            IllegalArgumentException.class,
            () -> Cast.castRow(nullElemRow, nullableSchema, nonNullSchema));
    assertTrue(elemEx.getMessage().contains("non-nullable collection element"));

    Map<String, Integer> nullKeyMap = new HashMap<>();
    nullKeyMap.put(null, 1);
    Row nullKeyRow =
        Row.withSchema(nullableSchema)
            .addValues(1, Collections.singletonList(1), nullKeyMap, validNested)
            .build();
    IllegalArgumentException keyEx =
        assertThrows(
            IllegalArgumentException.class,
            () -> Cast.castRow(nullKeyRow, nullableSchema, nonNullSchema));
    assertTrue(keyEx.getMessage().contains("non-nullable key"));

    Map<String, Integer> nullValMap = new HashMap<>();
    nullValMap.put("k", null);
    Row nullValRow =
        Row.withSchema(nullableSchema)
            .addValues(1, Collections.singletonList(1), nullValMap, validNested)
            .build();
    IllegalArgumentException valEx =
        assertThrows(
            IllegalArgumentException.class,
            () -> Cast.castRow(nullValRow, nullableSchema, nonNullSchema));
    assertTrue(valEx.getMessage().contains("non-nullable value"));

    Row nullNestedFieldRow =
        Row.withSchema(nullableSchema)
            .addValues(
                1,
                Collections.singletonList(1),
                ImmutableMap.of("k", 1),
                Row.withSchema(nestedNullable).addValue(null).build())
            .build();
    IllegalArgumentException nestedEx =
        assertThrows(
            IllegalArgumentException.class,
            () -> Cast.castRow(nullNestedFieldRow, nullableSchema, nonNullSchema));
    assertTrue(nestedEx.getMessage().contains("n"));

    // Public Cast.castValue enforces matching collection/map narrowing checks.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            Cast.castValue(
                Collections.singletonList(null),
                Schema.FieldType.array(Schema.FieldType.INT32.withNullable(true)),
                Schema.FieldType.array(Schema.FieldType.INT32)));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            Cast.castValue(
                nullValMap,
                Schema.FieldType.map(
                    Schema.FieldType.STRING, Schema.FieldType.INT32.withNullable(true)),
                Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.INT32)));
  }

  @Test
  public void testCastLogicalTypesNormalizeAndValidate() {
    Schema fixed4Schema =
        Schema.of(Schema.Field.of("s", Schema.FieldType.logicalType(FixedString.of(4))));
    Schema fixed8Schema =
        Schema.of(Schema.Field.of("s", Schema.FieldType.logicalType(FixedString.of(8))));

    // Widening FixedString(4) -> FixedString(8) must right-pad to length 8.
    Row row4 = Row.withSchema(fixed4Schema).addValue("abcd").build();
    Row widened = Cast.castRow(row4, fixed4Schema, fixed8Schema);
    assertEquals("abcd    ", widened.getLogicalTypeValue("s", String.class));

    // Narrowing FixedString(8) -> FixedString(4) must reject overlong values.
    Row row8 = Row.withSchema(fixed8Schema).addValue("abcdefgh").build();
    assertThrows(
        IllegalArgumentException.class, () -> Cast.castRow(row8, fixed8Schema, fixed4Schema));

    // VariableString narrowing must reject overlong values.
    Schema var10 =
        Schema.of(Schema.Field.of("s", Schema.FieldType.logicalType(VariableString.of(10))));
    Schema var4 =
        Schema.of(Schema.Field.of("s", Schema.FieldType.logicalType(VariableString.of(4))));
    Row longVarRow = Row.withSchema(var10).addValue("abcdefgh").build();
    assertThrows(IllegalArgumentException.class, () -> Cast.castRow(longVarRow, var10, var4));

    // FixedBytes length mismatch must fail.
    Schema bytes4 = Schema.of(Schema.Field.of("b", Schema.FieldType.logicalType(FixedBytes.of(4))));
    Schema bytes8 = Schema.of(Schema.Field.of("b", Schema.FieldType.logicalType(FixedBytes.of(8))));
    Row b4Row = Row.withSchema(bytes4).addValue(new byte[] {1, 2, 3, 4}).build();
    assertThrows(IllegalArgumentException.class, () -> Cast.castRow(b4Row, bytes4, bytes8));

    // Incompatible logical types (DATE -> TIME) must fail rather than corrupting the field.
    Schema dateSchema =
        Schema.of(Schema.Field.of("d", Schema.FieldType.logicalType(SqlTypes.DATE)));
    Schema timeSchema =
        Schema.of(Schema.Field.of("d", Schema.FieldType.logicalType(SqlTypes.TIME)));
    Row dateRow = Row.withSchema(dateSchema).addValue(LocalDate.of(2025, 1, 2)).build();
    assertThrows(ClassCastException.class, () -> Cast.castRow(dateRow, dateSchema, timeSchema));

    // Identical logical type with null or matching output UUID uses exact identity.
    Schema sameFixed4 =
        Schema.of(Schema.Field.of("s", Schema.FieldType.logicalType(FixedString.of(4))));
    sameFixed4.setUUID(null);
    assertSame(row4, Cast.castRow(row4, fixed4Schema, sameFixed4));
  }

  @Test
  public void testCastRowFastPathsDecimalAndNonCollectionIterable() {
    // 1. CastDoFn (preserveExactUuid=false) treats distinct random UUIDs on structurally equal
    //    top-level and nested ROW / ARRAY<ROW> / MAP<K, ROW> schemas as zero-copy exact identity.
    Schema innerIn = Schema.of(Schema.Field.of("x", Schema.FieldType.INT32));
    Schema outerIn =
        Schema.of(
            Schema.Field.of("r", Schema.FieldType.row(innerIn)),
            Schema.Field.of("arr", Schema.FieldType.array(Schema.FieldType.row(innerIn))),
            Schema.Field.of(
                "m", Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.row(innerIn))));

    Schema innerOut = Schema.of(Schema.Field.of("x", Schema.FieldType.INT32));
    Schema outerOut =
        Schema.of(
            Schema.Field.of("r", Schema.FieldType.row(innerOut)),
            Schema.Field.of("arr", Schema.FieldType.array(Schema.FieldType.row(innerOut))),
            Schema.Field.of(
                "m",
                Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.row(innerOut))));

    Row innerRow = Row.withSchema(innerIn).addValue(7).build();
    Row outerRow =
        Row.withSchema(outerIn)
            .addValues(
                innerRow, Collections.singletonList(innerRow), ImmutableMap.of("k", innerRow))
            .build();
    Cast.RowCastPlan transformPlan = Cast.RowCastPlan.compile(outerIn, outerOut, false);
    assertSame(outerRow, transformPlan.cast(outerRow));
    // And Cast.castRow with identical Schema reference short-circuits before cache lookup.
    assertSame(outerRow, Cast.castRow(outerRow, outerIn, outerIn));

    // 2. Nullability-only narrowing on List and Map returns containers zero-copy when non-null.
    Schema nullableContainers =
        Schema.of(
            Schema.Field.of(
                "arr", Schema.FieldType.array(Schema.FieldType.INT32.withNullable(true))),
            Schema.Field.of(
                "m",
                Schema.FieldType.map(
                    Schema.FieldType.STRING.withNullable(true),
                    Schema.FieldType.INT32.withNullable(true))));
    Schema nonNullContainers =
        Schema.of(
            Schema.Field.of("arr", Schema.FieldType.array(Schema.FieldType.INT32)),
            Schema.Field.of(
                "m", Schema.FieldType.map(Schema.FieldType.STRING, Schema.FieldType.INT32)));
    List<Integer> origList = Arrays.asList(1, 2, 3);
    Map<String, Integer> origMap = ImmutableMap.of("a", 1, "b", 2);
    Row containerRow = Row.withSchema(nullableContainers).addValues(origList, origMap).build();
    Row narrowedContainers = Cast.castRow(containerRow, nullableContainers, nonNullContainers);
    assertSame(containerRow.getValue("arr"), narrowedContainers.getValue("arr"));
    assertSame(containerRow.getValue("m"), narrowedContainers.getValue("m"));

    // 3. DECIMAL numeric casts & non-Collection Iterable cast.
    Schema numIn =
        Schema.of(
            Schema.Field.of("i", Schema.FieldType.INT32),
            Schema.Field.of("l", Schema.FieldType.INT64),
            Schema.Field.of("d", Schema.FieldType.DOUBLE),
            Schema.Field.of("it", Schema.FieldType.iterable(Schema.FieldType.INT16)));
    Schema numOut =
        Schema.of(
            Schema.Field.of("i", Schema.FieldType.DECIMAL),
            Schema.Field.of("l", Schema.FieldType.DECIMAL),
            Schema.Field.of("d", Schema.FieldType.DECIMAL),
            Schema.Field.of("it", Schema.FieldType.iterable(Schema.FieldType.INT32)));
    Iterable<Short> nonCollectionIterable = () -> Arrays.asList((short) 4, (short) 5).iterator();
    Row numRow = Row.withSchema(numIn).attachValues(10, 20L, 1.5, nonCollectionIterable);
    Row castNum = Cast.castRow(numRow, numIn, numOut);
    assertEquals(BigDecimal.valueOf(10), castNum.getDecimal("i"));
    assertEquals(BigDecimal.valueOf(20L), castNum.getDecimal("l"));
    assertEquals(new BigDecimal(1.5), castNum.getDecimal("d"));
    assertEquals(Arrays.asList(4, 5), castNum.getValue("it"));
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class CastTestPojo {
    public int a;
    public @javax.annotation.Nullable String b;
    public long c;

    public CastTestPojo() {}

    public CastTestPojo(int a, @javax.annotation.Nullable String b, long c) {
      this.a = a;
      this.b = b;
      this.c = c;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof CastTestPojo)) {
        return false;
      }
      CastTestPojo that = (CastTestPojo) o;
      return a == that.a && c == that.c && Objects.equals(b, that.b);
    }

    @Override
    public int hashCode() {
      return Objects.hash(a, b, c);
    }
  }

  @Test
  @Category(NeedsRunner.class)
  public void testCastPojoInputAndNarrowingPipeline() {
    Schema targetSchema =
        Schema.of(
            Schema.Field.of("a", Schema.FieldType.INT64),
            Schema.Field.of("b", Schema.FieldType.STRING));

    PCollection<Row> output =
        pipeline
            .apply(Create.of(new CastTestPojo(7, "ok", 99L)))
            .apply(Cast.narrowing(targetSchema));

    PAssert.that(output)
        .containsInAnyOrder(Row.withSchema(targetSchema).addValues(7L, "ok").build());
    pipeline.run();
  }
}
