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

import static junit.framework.TestCase.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.transforms.RenameFields.RenamePair;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;

/** Tests for {@link RenameFields}. */
public class RenameFieldsTest {
  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  @Category(NeedsRunner.class)
  public void renameTopLevelFields() {
    Schema schema = Schema.builder().addStringField("field1").addInt32Field("field2").build();
    PCollection<Row> renamed =
        pipeline
            .apply(
                Create.of(
                        Row.withSchema(schema).addValues("one", 1).build(),
                        Row.withSchema(schema).addValues("two", 2).build())
                    .withRowSchema(schema))
            .apply(RenameFields.<Row>create().rename("field1", "new1").rename("field2", "new2"));
    Schema expectedSchema = Schema.builder().addStringField("new1").addInt32Field("new2").build();
    assertEquals(expectedSchema, renamed.getSchema());
    List<Row> expectedRows =
        ImmutableList.of(
            Row.withSchema(expectedSchema).addValues("one", 1).build(),
            Row.withSchema(expectedSchema).addValues("two", 2).build());
    PAssert.that(renamed).containsInAnyOrder(expectedRows);
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void renameNestedFields() {
    Schema nestedSchema = Schema.builder().addStringField("field1").addInt32Field("field2").build();
    Schema schema =
        Schema.builder().addStringField("field1").addRowField("nested", nestedSchema).build();

    PCollection<Row> renamed =
        pipeline
            .apply(
                Create.of(
                        Row.withSchema(schema)
                            .addValues(
                                "one", Row.withSchema(nestedSchema).addValues("one", 1).build())
                            .build(),
                        Row.withSchema(schema)
                            .addValues(
                                "two", Row.withSchema(nestedSchema).addValues("two", 1).build())
                            .build())
                    .withRowSchema(schema))
            .apply(
                RenameFields.<Row>create()
                    .rename("nested.field1", "new1")
                    .rename("nested.field2", "new2"));

    Schema expectedNestedSchema =
        Schema.builder().addStringField("new1").addInt32Field("new2").build();
    Schema expectedSchema =
        Schema.builder()
            .addStringField("field1")
            .addRowField("nested", expectedNestedSchema)
            .build();
    assertEquals(expectedSchema, renamed.getSchema());

    List<Row> expectedRows =
        ImmutableList.of(
            Row.withSchema(expectedSchema)
                .addValues("one", Row.withSchema(expectedNestedSchema).addValues("one", 1).build())
                .build(),
            Row.withSchema(expectedSchema)
                .addValues("two", Row.withSchema(expectedNestedSchema).addValues("two", 1).build())
                .build());

    PAssert.that(renamed).containsInAnyOrder(expectedRows);
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void renameTopLevelAndNestedFields() {
    Schema nestedSchema = Schema.builder().addStringField("field1").addInt32Field("field2").build();
    Schema schema =
        Schema.builder().addStringField("field1").addRowField("nested", nestedSchema).build();

    PCollection<Row> renamed =
        pipeline
            .apply(
                Create.of(
                        Row.withSchema(schema)
                            .addValues(
                                "one", Row.withSchema(nestedSchema).addValues("one", 1).build())
                            .build(),
                        Row.withSchema(schema)
                            .addValues(
                                "two", Row.withSchema(nestedSchema).addValues("two", 1).build())
                            .build())
                    .withRowSchema(schema))
            .apply(
                RenameFields.<Row>create()
                    .rename("field1", "top1")
                    .rename("nested", "newnested")
                    .rename("nested.field1", "new1")
                    .rename("nested.field2", "new2"));

    Schema expectedNestedSchema =
        Schema.builder().addStringField("new1").addInt32Field("new2").build();
    Schema expectedSchema =
        Schema.builder()
            .addStringField("top1")
            .addRowField("newnested", expectedNestedSchema)
            .build();
    assertEquals(expectedSchema, renamed.getSchema());

    List<Row> expectedRows =
        ImmutableList.of(
            Row.withSchema(expectedSchema)
                .addValues("one", Row.withSchema(expectedNestedSchema).addValues("one", 1).build())
                .build(),
            Row.withSchema(expectedSchema)
                .addValues("two", Row.withSchema(expectedNestedSchema).addValues("two", 1).build())
                .build());

    PAssert.that(renamed).containsInAnyOrder(expectedRows);
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void renameNestedInArrayFields() {
    Schema nestedSchema = Schema.builder().addStringField("field1").addInt32Field("field2").build();
    Schema schema =
        Schema.builder().addArrayField("array", Schema.FieldType.row(nestedSchema)).build();

    PCollection<Row> renamed =
        pipeline
            .apply(
                Create.of(
                        Row.withSchema(schema)
                            .addValue(
                                ImmutableList.of(
                                    Row.withSchema(nestedSchema).addValues("one", 1).build()))
                            .build(),
                        Row.withSchema(schema)
                            .addValue(
                                ImmutableList.of(
                                    Row.withSchema(nestedSchema).addValues("two", 1).build()))
                            .build())
                    .withRowSchema(schema))
            .apply(
                RenameFields.<Row>create()
                    .rename("array.field1", "new1")
                    .rename("array.field2", "new2"));

    Schema expectedNestedSchema =
        Schema.builder().addStringField("new1").addInt32Field("new2").build();
    Schema expectedSchema =
        Schema.builder().addArrayField("array", Schema.FieldType.row(expectedNestedSchema)).build();
    assertEquals(expectedSchema, renamed.getSchema());

    List<Row> expectedRows =
        ImmutableList.of(
            Row.withSchema(expectedSchema)
                .addValue(
                    ImmutableList.of(
                        Row.withSchema(expectedNestedSchema).addValues("one", 1).build()))
                .build(),
            Row.withSchema(expectedSchema)
                .addValue(
                    ImmutableList.of(
                        Row.withSchema(expectedNestedSchema).addValues("two", 1).build()))
                .build());

    PAssert.that(renamed).containsInAnyOrder(expectedRows);
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void renameNestedInMapFields() {
    Schema nestedSchema = Schema.builder().addStringField("field1").addInt32Field("field2").build();
    Schema schema =
        Schema.builder()
            .addMapField("map", Schema.FieldType.STRING, Schema.FieldType.row(nestedSchema))
            .build();

    PCollection<Row> renamed =
        pipeline
            .apply(
                Create.of(
                        Row.withSchema(schema)
                            .addValue(
                                ImmutableMap.of(
                                    "k1", Row.withSchema(nestedSchema).addValues("one", 1).build()))
                            .build(),
                        Row.withSchema(schema)
                            .addValue(
                                ImmutableMap.of(
                                    "k2", Row.withSchema(nestedSchema).addValues("two", 1).build()))
                            .build())
                    .withRowSchema(schema))
            .apply(
                RenameFields.<Row>create()
                    .rename("map.field1", "new1")
                    .rename("map.field2", "new2"));

    Schema expectedNestedSchema =
        Schema.builder().addStringField("new1").addInt32Field("new2").build();
    Schema expectedSchema =
        Schema.builder()
            .addMapField("map", Schema.FieldType.STRING, Schema.FieldType.row(expectedNestedSchema))
            .build();
    assertEquals(expectedSchema, renamed.getSchema());

    List<Row> expectedRows =
        ImmutableList.of(
            Row.withSchema(expectedSchema)
                .addValue(
                    ImmutableMap.of(
                        "k1", Row.withSchema(expectedNestedSchema).addValues("one", 1).build()))
                .build(),
            Row.withSchema(expectedSchema)
                .addValue(
                    ImmutableMap.of(
                        "k2", Row.withSchema(expectedNestedSchema).addValues("two", 1).build()))
                .build());

    PAssert.that(renamed).containsInAnyOrder(expectedRows);
    pipeline.run();
  }

  @Test
  public void testRenameRow() {
    Schema nestedSchema = Schema.builder().addStringField("field1").addInt32Field("field2").build();
    Schema schema =
        Schema.builder().addStringField("field1").addRowField("nested", nestedSchema).build();

    Schema expectedNestedSchema =
        Schema.builder().addStringField("bottom1").addInt32Field("bottom2").build();
    Schema expectedSchema =
        Schema.builder()
            .addStringField("top1")
            .addRowField("top_nested", expectedNestedSchema)
            .build();

    List<RenamePair> renames =
        ImmutableList.of(
                RenamePair.of(FieldAccessDescriptor.withFieldNames("field1"), "top1"),
                RenamePair.of(FieldAccessDescriptor.withFieldNames("nested"), "top_nested"),
                RenamePair.of(FieldAccessDescriptor.withFieldNames("nested.field1"), "bottom1"),
                RenamePair.of(FieldAccessDescriptor.withFieldNames("nested.field2"), "bottom2"))
            .stream()
            .map(r -> r.resolve(schema))
            .collect(Collectors.toList());

    RenameFields.RowRenamePlan plan = RenameFields.buildRenamePlan(schema, renames);

    assertEquals(expectedSchema, plan.outputSchema);

    Row row =
        Row.withSchema(schema)
            .withFieldValue("field1", "one")
            .withFieldValue(
                "nested",
                Row.withSchema(nestedSchema)
                    .withFieldValue("field1", "one")
                    .withFieldValue("field2", 1)
                    .build())
            .build();
    Row expectedRow =
        Row.withSchema(expectedSchema)
            .withFieldValue("top1", "one")
            .withFieldValue(
                "top_nested",
                Row.withSchema(expectedNestedSchema)
                    .withFieldValue("bottom1", "one")
                    .withFieldValue("bottom2", 1)
                    .build())
            .build();

    Row renamedRow = plan.rename(row);
    assertEquals(expectedRow, renamedRow);
  }

  @Test
  public void testRenameMapWithCompositeRowKeyDoesNotAlterKey() {
    Schema keySchema = Schema.builder().addStringField("k").addInt32Field("idx").build();
    Schema valSchema = Schema.builder().addStringField("v1").addInt32Field("v2").build();
    Schema schema =
        Schema.builder()
            .addMapField("m", Schema.FieldType.row(keySchema), Schema.FieldType.row(valSchema))
            .build();
    List<RenamePair> renames =
        ImmutableList.of(RenamePair.of(FieldAccessDescriptor.withFieldNames("m.v1"), "renamed_v1"))
            .stream()
            .map(r -> r.resolve(schema))
            .collect(Collectors.toList());

    RenameFields.RowRenamePlan plan = RenameFields.buildRenamePlan(schema, renames);
    assertEquals(
        keySchema, plan.outputSchema.getField("m").getType().getMapKeyType().getRowSchema());
    Schema expectedValSchema =
        Schema.builder().addStringField("renamed_v1").addInt32Field("v2").build();
    assertEquals(
        expectedValSchema,
        plan.outputSchema.getField("m").getType().getMapValueType().getRowSchema());

    Row keyRow = Row.withSchema(keySchema).addValues("a", 1).build();
    Row valRow = Row.withSchema(valSchema).addValues("hello", 2).build();
    Row inputRow = Row.withSchema(schema).addValue(ImmutableMap.of(keyRow, valRow)).build();
    Row renamed = plan.rename(inputRow);
    Row expectedValRow = Row.withSchema(expectedValSchema).addValues("hello", 2).build();
    assertEquals(ImmutableMap.of(keyRow, expectedValRow), renamed.getMap("m"));
  }

  @Test
  @Category(NeedsRunner.class)
  public void testEmptyRenameReturnsFreshPCollectionAllowingSetRowSchema() {
    Schema schema = Schema.builder().addStringField("f1").addInt32Field("f2").build();
    Schema customSchema = Schema.builder().addStringField("renamed1").addInt32Field("f2").build();
    PCollection<Row> input =
        pipeline.apply(
            Create.of(Row.withSchema(schema).addValues("a", 1).build()).withRowSchema(schema));
    // Callers such as Beam SQL's BeamIOSinkRel chain .setRowSchema(...) on empty RenameFields.
    PCollection<Row> renamed = input.apply(RenameFields.<Row>create()).setRowSchema(customSchema);
    assertNotSame(input, renamed);
    assertEquals(customSchema, renamed.getSchema());
    PAssert.that(renamed)
        .containsInAnyOrder(Row.withSchema(customSchema).addValues("a", 1).build());
    pipeline.run();
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class RenameInnerPojo {
    public String leaf;

    public RenameInnerPojo() {}

    public RenameInnerPojo(String leaf) {
      this.leaf = leaf;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      return o instanceof RenameInnerPojo && Objects.equals(leaf, ((RenameInnerPojo) o).leaf);
    }

    @Override
    public int hashCode() {
      return Objects.hash(leaf);
    }
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class RenameMidPojo {
    public @Nullable RenameInnerPojo inner;

    public RenameMidPojo() {}

    public RenameMidPojo(@Nullable RenameInnerPojo inner) {
      this.inner = inner;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      return o instanceof RenameMidPojo && Objects.equals(inner, ((RenameMidPojo) o).inner);
    }

    @Override
    public int hashCode() {
      return Objects.hash(inner);
    }
  }

  @DefaultSchema(JavaFieldSchema.class)
  public static class RenameOuterPojo {
    public String top;
    public @Nullable RenameMidPojo mid;
    public @Nullable List<RenameInnerPojo> list;
    public @Nullable Map<String, RenameInnerPojo> map;

    public RenameOuterPojo() {}

    public RenameOuterPojo(
        String top,
        @Nullable RenameMidPojo mid,
        @Nullable List<RenameInnerPojo> list,
        @Nullable Map<String, RenameInnerPojo> map) {
      this.top = top;
      this.mid = mid;
      this.list = list;
      this.map = map;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (!(o instanceof RenameOuterPojo)) {
        return false;
      }
      RenameOuterPojo that = (RenameOuterPojo) o;
      return Objects.equals(top, that.top)
          && Objects.equals(mid, that.mid)
          && Objects.equals(list, that.list)
          && Objects.equals(map, that.map);
    }

    @Override
    public int hashCode() {
      return Objects.hash(top, mid, list, map);
    }
  }

  @Test
  @Category(NeedsRunner.class)
  public void testRenameDepthTwoNullNestedAndPojoInput() {
    RenameOuterPojo populated =
        new RenameOuterPojo(
            "t1",
            new RenameMidPojo(new RenameInnerPojo("deep")),
            Collections.singletonList(new RenameInnerPojo("elem")),
            ImmutableMap.of("k", new RenameInnerPojo("val")));
    RenameOuterPojo allNullNested = new RenameOuterPojo("t2", null, null, null);

    PCollection<Row> renamed =
        pipeline
            .apply(Create.of(populated, allNullNested))
            .apply(
                RenameFields.<RenameOuterPojo>create()
                    .rename("mid.inner.leaf", "renamedLeaf")
                    .rename("list.leaf", "listLeaf")
                    .rename("map.leaf", "mapLeaf"));

    Schema renamedInner = Schema.builder().addStringField("renamedLeaf").build();
    Schema renamedMid = Schema.builder().addNullableRowField("inner", renamedInner).build();
    Schema renamedListInner = Schema.builder().addStringField("listLeaf").build();
    Schema renamedMapInner = Schema.builder().addStringField("mapLeaf").build();
    Schema expectedSchema =
        Schema.builder()
            .addStringField("top")
            .addNullableRowField("mid", renamedMid)
            .addNullableArrayField("list", Schema.FieldType.row(renamedListInner))
            .addNullableMapField(
                "map", Schema.FieldType.STRING, Schema.FieldType.row(renamedMapInner))
            .build();
    assertEquals(expectedSchema, renamed.getSchema());

    Row expectedPopulated =
        Row.withSchema(expectedSchema)
            .addValues(
                "t1",
                Row.withSchema(renamedMid)
                    .addValue(Row.withSchema(renamedInner).addValue("deep").build())
                    .build(),
                Collections.singletonList(
                    Row.withSchema(renamedListInner).addValue("elem").build()),
                ImmutableMap.of("k", Row.withSchema(renamedMapInner).addValue("val").build()))
            .build();
    Row expectedNullNested =
        Row.withSchema(expectedSchema).addValues("t2", null, null, null).build();

    PAssert.that(renamed).containsInAnyOrder(expectedPopulated, expectedNullNested);
    pipeline.run();
  }

  @Test
  public void testRenamePlanSparseNullNonListIterableAndMapNullValue() {
    Schema inner = Schema.builder().addStringField("a").build();
    Schema schema =
        Schema.builder()
            .addStringField("id")
            .addNullableIterableField("it", Schema.FieldType.row(inner).withNullable(true))
            .addNullableMapField(
                "m", Schema.FieldType.STRING, Schema.FieldType.row(inner).withNullable(true))
            .build();
    List<RenamePair> renames =
        ImmutableList.of(
                RenamePair.of(FieldAccessDescriptor.withFieldNames("it.a"), "b"),
                RenamePair.of(FieldAccessDescriptor.withFieldNames("m.a"), "c"))
            .stream()
            .map(r -> r.resolve(schema))
            .collect(Collectors.toList());
    RenameFields.RowRenamePlan plan = RenameFields.buildRenamePlan(schema, renames);

    // Sparse-null row hits zero-copy fast path.
    Row nullRow = Row.withSchema(schema).addValues("x", null, null).build();
    Row renamedNull = plan.rename(nullRow);
    assertEquals("x", renamedNull.getString("id"));
    assertNull(renamedNull.getValue("it"));
    assertNull(renamedNull.getValue("m"));

    // Non-List Iterable with null element and Map with null value.
    Row innerRow = Row.withSchema(inner).addValue("v").build();
    Iterable<Row> nonList = () -> ImmutableList.of(innerRow).iterator();
    Map<String, Row> mapWithNull = new HashMap<>();
    mapWithNull.put("k1", innerRow);
    mapWithNull.put("k2", null);
    Row populated = Row.withSchema(schema).attachValues("y", nonList, mapWithNull);
    Row renamed = plan.rename(populated);
    Schema expectedIt = Schema.builder().addStringField("b").build();
    Schema expectedM = Schema.builder().addStringField("c").build();
    assertEquals(
        Collections.singletonList(Row.withSchema(expectedIt).addValue("v").build()),
        renamed.getValue("it"));
    Map<String, Row> renamedMap = renamed.getMap("m");
    assertEquals(Row.withSchema(expectedM).addValue("v").build(), renamedMap.get("k1"));
    assertNull(renamedMap.get("k2"));
  }
}
