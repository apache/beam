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
import static org.hamcrest.CoreMatchers.allOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.collection.IsIterableContainingInAnyOrder.containsInAnyOrder;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.TypeName;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.logicaltypes.OneOfType;
import org.apache.beam.sdk.schemas.transforms.CoGroup.By;
import org.apache.beam.sdk.schemas.utils.SchemaTestUtils.RowFieldMatcherIterableFieldAnyOrder;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.testing.UsesSchema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.OutputBuilder;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TimestampedValue;
import org.hamcrest.Matcher;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link CoGroup}. */
@RunWith(JUnit4.class)
@Category(UsesSchema.class)
@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
})
public class CoGroupTest {
  @Rule public final transient TestPipeline pipeline = TestPipeline.create();
  @Rule public transient ExpectedException thrown = ExpectedException.none();

  private static final Schema CG_SCHEMA_1 =
      Schema.builder()
          .addStringField("user")
          .addInt32Field("count")
          .addStringField("country")
          .build();

  @DefaultSchema(JavaFieldSchema.class)
  public static class CgPojo {
    public String user;
    public int count;
    public String country;

    public CgPojo() {}

    public CgPojo(String user, int count, String country) {
      this.user = user;
      this.count = count;
      this.country = country;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof CgPojo)) {
        return false;
      }
      CgPojo cgPojo = (CgPojo) o;
      return count == cgPojo.count
          && Objects.equals(user, cgPojo.user)
          && Objects.equals(country, cgPojo.country);
    }

    @Override
    public int hashCode() {
      return Objects.hash(user, count, country);
    }
  }

  private static final Schema SIMPLE_CG_KEY_SCHEMA =
      Schema.builder().addStringField("user").addStringField("country").build();

  @Test
  @Category(NeedsRunner.class)
  public void testCoGroupByFieldNames() {
    // Input
    PCollection<Row> pc1 =
        pipeline
            .apply(
                "Create1",
                Create.of(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 2, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 3, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 4, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 5, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 6, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 7, "ar").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 8, "ar").build()))
            .setRowSchema(CG_SCHEMA_1);
    PCollection<Row> pc2 =
        pipeline
            .apply(
                "Create2",
                Create.of(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 9, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 10, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 11, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 12, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 13, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 14, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 15, "ar").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 16, "ar").build()))
            .setRowSchema(CG_SCHEMA_1);
    PCollection<Row> pc3 =
        pipeline
            .apply(
                "Create3",
                Create.of(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 17, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 18, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 19, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 20, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 21, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 22, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 23, "ar").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 24, "ar").build()))
            .setRowSchema(CG_SCHEMA_1);

    // Output
    Schema expectedSchema =
        Schema.builder()
            .addRowField("key", SIMPLE_CG_KEY_SCHEMA)
            .addIterableField("pc1", FieldType.row(CG_SCHEMA_1))
            .addIterableField("pc2", FieldType.row(CG_SCHEMA_1))
            .addIterableField("pc3", FieldType.row(CG_SCHEMA_1))
            .build();

    Row key1Joined =
        Row.withSchema(expectedSchema)
            .addValue(Row.withSchema(SIMPLE_CG_KEY_SCHEMA).addValues("user1", "us").build())
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 2, "us").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 9, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 10, "us").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 17, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 18, "us").build()))
            .build();

    Row key2Joined =
        Row.withSchema(expectedSchema)
            .addValue(Row.withSchema(SIMPLE_CG_KEY_SCHEMA).addValues("user1", "il").build())
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 3, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 4, "il").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 11, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 12, "il").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 19, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 20, "il").build()))
            .build();

    Row key3Joined =
        Row.withSchema(expectedSchema)
            .addValue(Row.withSchema(SIMPLE_CG_KEY_SCHEMA).addValues("user2", "fr").build())
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 5, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 6, "fr").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 13, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 14, "fr").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 21, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 22, "fr").build()))
            .build();

    Row key4Joined =
        Row.withSchema(expectedSchema)
            .addValue(Row.withSchema(SIMPLE_CG_KEY_SCHEMA).addValues("user2", "ar").build())
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 7, "ar").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 8, "ar").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 15, "ar").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 16, "ar").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 23, "ar").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 24, "ar").build()))
            .build();

    PCollection<Row> joined =
        PCollectionTuple.of("pc1", pc1, "pc2", pc2, "pc3", pc3)
            .apply("CoGroup", CoGroup.join(By.fieldNames("user", "country")));
    List<Row> expected = ImmutableList.of(key1Joined, key2Joined, key3Joined, key4Joined);
    PAssert.that(joined).satisfies(actual -> containsJoinedFields(expected, actual));
    pipeline.run();
  }

  private static final Schema CG_SCHEMA_2 =
      Schema.builder()
          .addStringField("user2")
          .addInt32Field("count2")
          .addStringField("country2")
          .build();

  private static final Schema CG_SCHEMA_3 =
      Schema.builder()
          .addStringField("user3")
          .addInt32Field("count3")
          .addStringField("country3")
          .build();

  @Test
  @Category(NeedsRunner.class)
  public void testCoGroupByDifferentFields() {
    // Inputs.
    PCollection<Row> pc1 =
        pipeline
            .apply(
                "Create1",
                Create.of(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 2, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 3, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 4, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 5, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 6, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 7, "ar").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 8, "ar").build()))
            .setRowSchema(CG_SCHEMA_1);
    PCollection<Row> pc2 =
        pipeline
            .apply(
                "Create2",
                Create.of(
                    Row.withSchema(CG_SCHEMA_2).addValues("user1", 9, "us").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user1", 10, "us").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user1", 11, "il").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user1", 12, "il").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user2", 13, "fr").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user2", 14, "fr").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user2", 15, "ar").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user2", 16, "ar").build()))
            .setRowSchema(CG_SCHEMA_2);
    PCollection<Row> pc3 =
        pipeline
            .apply(
                "Create3",
                Create.of(
                    Row.withSchema(CG_SCHEMA_3).addValues("user1", 17, "us").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user1", 18, "us").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user1", 19, "il").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user1", 20, "il").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user2", 21, "fr").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user2", 22, "fr").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user2", 23, "ar").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user2", 24, "ar").build()))
            .setRowSchema(CG_SCHEMA_3);

    // Expected outputs
    Schema expectedSchema =
        Schema.builder()
            .addRowField("key", SIMPLE_CG_KEY_SCHEMA)
            .addIterableField("pc1", FieldType.row(CG_SCHEMA_1))
            .addIterableField("pc2", FieldType.row(CG_SCHEMA_2))
            .addIterableField("pc3", FieldType.row(CG_SCHEMA_3))
            .build();
    Row key1Joined =
        Row.withSchema(expectedSchema)
            .addValue(Row.withSchema(SIMPLE_CG_KEY_SCHEMA).addValues("user1", "us").build())
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 2, "us").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_2).addValues("user1", 9, "us").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user1", 10, "us").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_3).addValues("user1", 17, "us").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user1", 18, "us").build()))
            .build();

    Row key2Joined =
        Row.withSchema(expectedSchema)
            .addValue(Row.withSchema(SIMPLE_CG_KEY_SCHEMA).addValues("user1", "il").build())
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 3, "il").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user1", 4, "il").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_2).addValues("user1", 11, "il").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user1", 12, "il").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_3).addValues("user1", 19, "il").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user1", 20, "il").build()))
            .build();

    Row key3Joined =
        Row.withSchema(expectedSchema)
            .addValue(Row.withSchema(SIMPLE_CG_KEY_SCHEMA).addValues("user2", "fr").build())
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 5, "fr").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 6, "fr").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_2).addValues("user2", 13, "fr").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user2", 14, "fr").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_3).addValues("user2", 21, "fr").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user2", 22, "fr").build()))
            .build();

    Row key4Joined =
        Row.withSchema(expectedSchema)
            .addValue(Row.withSchema(SIMPLE_CG_KEY_SCHEMA).addValues("user2", "ar").build())
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 7, "ar").build(),
                    Row.withSchema(CG_SCHEMA_1).addValues("user2", 8, "ar").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_2).addValues("user2", 15, "ar").build(),
                    Row.withSchema(CG_SCHEMA_2).addValues("user2", 16, "ar").build()))
            .addIterable(
                Lists.newArrayList(
                    Row.withSchema(CG_SCHEMA_3).addValues("user2", 23, "ar").build(),
                    Row.withSchema(CG_SCHEMA_3).addValues("user2", 24, "ar").build()))
            .build();

    PCollection<Row> joined1 =
        PCollectionTuple.of("pc1", pc1, "pc2", pc2, "pc3", pc3)
            .apply(
                "CoGroup1",
                CoGroup.join("pc1", By.fieldNames("user", "country"))
                    .join("pc2", By.fieldNames("user2", "country2"))
                    .join("pc3", By.fieldNames("user3", "country3")));
    PCollection<Row> joined2 =
        PCollectionTuple.of("pc1", pc1, "pc2", pc2, "pc3", pc3)
            .apply(
                "CoGroup2",
                CoGroup.join("pc1", By.fieldNames("user", "country"))
                    .join("pc2", By.fieldNames("user2", "country2").withSideInput())
                    .join("pc3", By.fieldNames("user3", "country3")));
    PCollection<Row> joined3 =
        PCollectionTuple.of("pc1", pc1, "pc2", pc2, "pc3", pc3)
            .apply(
                "CoGroup3",
                CoGroup.join("pc1", By.fieldNames("user", "country"))
                    .join("pc2", By.fieldNames("user2", "country2").withSideInput())
                    .join("pc3", By.fieldNames("user3", "country3").withSideInput()));

    List<Row> expected = ImmutableList.of(key1Joined, key2Joined, key3Joined, key4Joined);

    PAssert.that(joined1).satisfies(actual -> containsJoinedFields(expected, actual));
    PAssert.that(joined2).satisfies(actual -> containsJoinedFields(expected, actual));
    PAssert.that(joined3).satisfies(actual -> containsJoinedFields(expected, actual));

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testNoMainInput() {
    PCollection<Row> pc1 =
        pipeline
            .apply(
                "Create1",
                Create.of(Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build()))
            .setRowSchema(CG_SCHEMA_1);
    PCollection<Row> pc2 =
        pipeline
            .apply(
                "Create2",
                Create.of(Row.withSchema(CG_SCHEMA_2).addValues("user1", 9, "us").build()))
            .setRowSchema(CG_SCHEMA_2);
    PCollection<Row> pc3 =
        pipeline
            .apply(
                "Create3",
                Create.of(Row.withSchema(CG_SCHEMA_3).addValues("user1", 17, "us").build()))
            .setRowSchema(CG_SCHEMA_3);

    thrown.expect(IllegalArgumentException.class);
    PCollectionTuple.of("pc1", pc1, "pc2", pc2, "pc3", pc3)
        .apply(
            "CoGroup1",
            CoGroup.join("pc1", By.fieldNames("user", "country").withSideInput())
                .join("pc2", By.fieldNames("user2", "country2").withSideInput())
                .join("pc3", By.fieldNames("user3", "country3").withSideInput()));
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testIllegalOuterJoinWithSideInput() {
    PCollection<Row> pc1 =
        pipeline
            .apply(
                "Create1",
                Create.of(Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build()))
            .setRowSchema(CG_SCHEMA_1);
    PCollection<Row> pc2 =
        pipeline
            .apply(
                "Create2",
                Create.of(Row.withSchema(CG_SCHEMA_2).addValues("user1", 9, "us").build()))
            .setRowSchema(CG_SCHEMA_2);
    PCollection<Row> pc3 =
        pipeline
            .apply(
                "Create3",
                Create.of(Row.withSchema(CG_SCHEMA_3).addValues("user1", 17, "us").build()))
            .setRowSchema(CG_SCHEMA_3);

    thrown.expect(IllegalArgumentException.class);
    PCollectionTuple.of("pc1", pc1, "pc2", pc2, "pc3", pc3)
        .apply(
            "CoGroup1",
            CoGroup.join("pc1", By.fieldNames("user", "country").withOptionalParticipation())
                .join("pc2", By.fieldNames("user2", "country2").withOptionalParticipation())
                .join("pc3", By.fieldNames("user3", "country3").withSideInput())
                .crossProductJoin());
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testUnderspecifiedCoGroup() {
    PCollection<Row> pc1 =
        pipeline
            .apply(
                "Create1",
                Create.of(Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build()))
            .setRowSchema(CG_SCHEMA_1);
    PCollection<Row> pc2 =
        pipeline
            .apply(
                "Create2",
                Create.of(Row.withSchema(CG_SCHEMA_2).addValues("user1", 9, "us").build()))
            .setRowSchema(CG_SCHEMA_2);
    PCollection<Row> pc3 =
        pipeline.apply(
            "Create3", Create.of(Row.withSchema(CG_SCHEMA_3).addValues("user1", 17, "us").build()));

    thrown.expect(IllegalArgumentException.class);
    PCollectionTuple.of("pc1", pc1, "pc2", pc2, "pc3", pc3)
        .apply(
            "CoGroup",
            CoGroup.join("pc1", By.fieldNames("user", "country"))
                .join("pc2", By.fieldNames("user2", "country2")));
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMismatchingKeys() {
    PCollection<Row> pc1 =
        pipeline
            .apply(
                "Create1",
                Create.of(Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build()))
            .setRowSchema(CG_SCHEMA_1);
    PCollection<Row> pc2 =
        pipeline
            .apply(
                "Create2",
                Create.of(Row.withSchema(CG_SCHEMA_1).addValues("user1", 9, "us").build()))
            .setRowSchema(CG_SCHEMA_1);

    thrown.expect(IllegalArgumentException.class);
    PCollectionTuple.of("pc1", pc1, "pc2", pc2)
        .apply(
            "CoGroup",
            CoGroup.join("pc1", By.fieldNames("user")).join("pc2", By.fieldNames("count")));
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testInnerJoin() {
    List<Row> pc1Rows =
        Lists.newArrayList(
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 2, "us").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 3, "il").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 4, "il").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 5, "fr").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 6, "fr").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 7, "ar").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 8, "ar").build());
    List<Row> pc2Rows =
        Lists.newArrayList(
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 9, "us").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 10, "us").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 11, "il").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 12, "il").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 13, "fr").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 14, "fr").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 15, "ar").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 16, "ar").build());
    List<Row> pc3Rows =
        Lists.newArrayList(
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 17, "us").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 18, "us").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 19, "il").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 20, "il").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 21, "fr").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 22, "fr").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 23, "ar").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 24, "ar").build());

    PCollection<Row> pc1 = pipeline.apply("Create1", Create.of(pc1Rows)).setRowSchema(CG_SCHEMA_1);
    PCollection<Row> pc2 = pipeline.apply("Create2", Create.of(pc2Rows)).setRowSchema(CG_SCHEMA_2);
    PCollection<Row> pc3 = pipeline.apply("Create3", Create.of(pc3Rows)).setRowSchema(CG_SCHEMA_3);

    Schema expectedSchema =
        Schema.builder()
            .addRowField("pc1", CG_SCHEMA_1)
            .addRowField("pc2", CG_SCHEMA_2)
            .addRowField("pc3", CG_SCHEMA_3)
            .build();

    PCollection<Row> joined =
        PCollectionTuple.of("pc1", pc1, "pc2", pc2, "pc3", pc3)
            .apply(
                "CoGroup",
                CoGroup.join("pc1", By.fieldNames("user", "country"))
                    .join("pc2", By.fieldNames("user2", "country2"))
                    .join("pc3", By.fieldNames("user3", "country3"))
                    .crossProductJoin());
    assertEquals(expectedSchema, joined.getSchema());

    List<Row> expectedJoinedRows =
        JoinTestUtils.innerJoin(
            pc1Rows,
            pc2Rows,
            pc3Rows,
            new String[] {"user", "country"},
            new String[] {"user2", "country2"},
            new String[] {"user3", "country3"},
            expectedSchema);

    PAssert.that(joined).containsInAnyOrder(expectedJoinedRows);
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testFullOuterJoin() {
    List<Row> pc1Rows =
        Lists.newArrayList(
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 2, "us").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 3, "il").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 4, "il").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 5, "fr").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 6, "fr").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 7, "ar").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 8, "ar").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user3", 7, "ar").build());

    List<Row> pc2Rows =
        Lists.newArrayList(
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 9, "us").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 10, "us").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 11, "il").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 12, "il").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 13, "fr").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 14, "fr").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 15, "ar").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 16, "ar").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 16, "es").build());

    List<Row> pc3Rows =
        Lists.newArrayList(
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 17, "us").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 18, "us").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 19, "il").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 20, "il").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 21, "fr").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 22, "fr").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 23, "ar").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 24, "ar").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user27", 24, "se").build());

    PCollection<Row> pc1 = pipeline.apply("Create1", Create.of(pc1Rows)).setRowSchema(CG_SCHEMA_1);
    PCollection<Row> pc2 = pipeline.apply("Create2", Create.of(pc2Rows)).setRowSchema(CG_SCHEMA_2);
    PCollection<Row> pc3 = pipeline.apply("Create3", Create.of(pc3Rows)).setRowSchema(CG_SCHEMA_3);

    // Full outer join, so any field might be null.
    Schema expectedSchema =
        Schema.builder()
            .addNullableField("pc1", FieldType.row(CG_SCHEMA_1))
            .addNullableField("pc2", FieldType.row(CG_SCHEMA_2))
            .addNullableField("pc3", FieldType.row(CG_SCHEMA_3))
            .build();

    PCollection<Row> joined =
        PCollectionTuple.of("pc1", pc1, "pc2", pc2, "pc3", pc3)
            .apply(
                "CoGroup",
                CoGroup.join("pc1", By.fieldNames("user", "country").withOptionalParticipation())
                    .join("pc2", By.fieldNames("user2", "country2").withOptionalParticipation())
                    .join("pc3", By.fieldNames("user3", "country3").withOptionalParticipation())
                    .crossProductJoin());
    assertEquals(expectedSchema, joined.getSchema());

    List<Row> expectedJoinedRows =
        JoinTestUtils.innerJoin(
            pc1Rows,
            pc2Rows,
            pc3Rows,
            new String[] {"user", "country"},
            new String[] {"user2", "country2"},
            new String[] {"user3", "country3"},
            expectedSchema);
    // Manually add the outer-join rows to the list of expected results.
    expectedJoinedRows.add(
        Row.withSchema(expectedSchema)
            .addValues(Row.withSchema(CG_SCHEMA_1).addValues("user3", 7, "ar").build(), null, null)
            .build());
    expectedJoinedRows.add(
        Row.withSchema(expectedSchema)
            .addValues(null, Row.withSchema(CG_SCHEMA_2).addValues("user2", 16, "es").build(), null)
            .build());
    expectedJoinedRows.add(
        Row.withSchema(expectedSchema)
            .addValues(
                null, null, Row.withSchema(CG_SCHEMA_3).addValues("user27", 24, "se").build())
            .build());

    PAssert.that(joined).containsInAnyOrder(expectedJoinedRows);
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testPartialOuterJoin() {
    List<Row> pc1Rows =
        Lists.newArrayList(
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 2, "us").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 3, "il").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user1", 4, "il").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 5, "fr").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 6, "fr").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 7, "ar").build(),
            Row.withSchema(CG_SCHEMA_1).addValues("user2", 8, "ar").build());

    List<Row> pc2Rows =
        Lists.newArrayList(
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 9, "us").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 10, "us").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 11, "il").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user1", 12, "il").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 13, "fr").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user2", 14, "fr").build(),
            Row.withSchema(CG_SCHEMA_2).addValues("user3", 7, "ar").build());

    List<Row> pc3Rows =
        Lists.newArrayList(
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 17, "us").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 18, "us").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 19, "il").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user1", 20, "il").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 21, "fr").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 22, "fr").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 23, "ar").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user2", 24, "ar").build(),
            Row.withSchema(CG_SCHEMA_3).addValues("user3", 25, "ar").build());

    PCollection<Row> pc1 = pipeline.apply("Create1", Create.of(pc1Rows)).setRowSchema(CG_SCHEMA_1);
    PCollection<Row> pc2 = pipeline.apply("Create2", Create.of(pc2Rows)).setRowSchema(CG_SCHEMA_2);
    PCollection<Row> pc3 = pipeline.apply("Create3", Create.of(pc3Rows)).setRowSchema(CG_SCHEMA_3);

    // Partial outer join. Missing entries in the "pc2" PCollection will be filled in with nulls,
    // but not others.
    Schema expectedSchema =
        Schema.builder()
            .addField("pc1", FieldType.row(CG_SCHEMA_1))
            .addNullableField("pc2", FieldType.row(CG_SCHEMA_2))
            .addField("pc3", FieldType.row(CG_SCHEMA_3))
            .build();

    PCollection<Row> joined =
        PCollectionTuple.of("pc1", pc1, "pc2", pc2, "pc3", pc3)
            .apply(
                "CoGroup",
                CoGroup.join("pc1", By.fieldNames("user", "country"))
                    .join("pc2", By.fieldNames("user2", "country2").withOptionalParticipation())
                    .join("pc3", By.fieldNames("user3", "country3"))
                    .crossProductJoin());
    assertEquals(expectedSchema, joined.getSchema());

    List<Row> expectedJoinedRows =
        JoinTestUtils.innerJoin(
            pc1Rows,
            pc2Rows,
            pc3Rows,
            new String[] {"user", "country"},
            new String[] {"user2", "country2"},
            new String[] {"user3", "country3"},
            expectedSchema);

    // Manually add the outer-join rows to the list of expected results. Missing results from the
    // middle (pc2) PCollection are filled in with nulls. Missing events from other PCollections
    // are not. Events with key ("user2", "ar) show up in pc1 and pc3 but not in pc2, so we expect
    // the outer join to still produce those rows, with nulls for pc2. Events with key
    // ("user3", "ar) however show up in p2 and pc3, but not in pc1; since pc1 is marked for
    // full participation (no outer join), these events should not be included in the join.
    expectedJoinedRows.add(
        Row.withSchema(expectedSchema)
            .addValues(
                Row.withSchema(CG_SCHEMA_1).addValues("user2", 7, "ar").build(),
                null,
                Row.withSchema(CG_SCHEMA_3).addValues("user2", 23, "ar").build())
            .build());
    expectedJoinedRows.add(
        Row.withSchema(expectedSchema)
            .addValues(
                Row.withSchema(CG_SCHEMA_1).addValues("user2", 7, "ar").build(),
                null,
                Row.withSchema(CG_SCHEMA_3).addValues("user2", 24, "ar").build())
            .build());
    expectedJoinedRows.add(
        Row.withSchema(expectedSchema)
            .addValues(
                Row.withSchema(CG_SCHEMA_1).addValues("user2", 8, "ar").build(),
                null,
                Row.withSchema(CG_SCHEMA_3).addValues("user2", 23, "ar").build())
            .build());
    expectedJoinedRows.add(
        Row.withSchema(expectedSchema)
            .addValues(
                Row.withSchema(CG_SCHEMA_1).addValues("user2", 8, "ar").build(),
                null,
                Row.withSchema(CG_SCHEMA_3).addValues("user2", 24, "ar").build())
            .build());

    PAssert.that(joined).containsInAnyOrder(expectedJoinedRows);
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testUnmatchedTags() {
    PCollection<Row> pc1 = pipeline.apply("Create1", Create.empty(CG_SCHEMA_1));
    PCollection<Row> pc2 = pipeline.apply("Create2", Create.empty(CG_SCHEMA_2));

    thrown.expect(IllegalArgumentException.class);

    PCollectionTuple.of("pc1", pc1, "pc2", pc2)
        .apply(
            CoGroup.join("pc1", By.fieldNames("user"))
                .join("pc3", By.fieldNames("user3"))
                .crossProductJoin());
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testPojo() {
    List<CgPojo> pc1Rows =
        Lists.newArrayList(
            new CgPojo("user1", 1, "us"),
            new CgPojo("user1", 2, "us"),
            new CgPojo("user1", 3, "il"),
            new CgPojo("user1", 4, "il"));

    List<CgPojo> pc2Rows =
        Lists.newArrayList(
            new CgPojo("user1", 3, "us"),
            new CgPojo("user1", 4, "us"),
            new CgPojo("user1", 5, "il"),
            new CgPojo("user1", 6, "il"));

    PCollection<CgPojo> pc1 = pipeline.apply("Create1", Create.of(pc1Rows));
    PCollection<CgPojo> pc2 = pipeline.apply("Create2", Create.of(pc2Rows));

    PCollection<Row> joined =
        PCollectionTuple.of("pc1", pc1)
            .and("pc2", pc2)
            .apply(
                CoGroup.join("pc1", By.fieldNames("user", "country"))
                    .join("pc2", By.fieldNames("user", "country")));

    Schema expectedSchema =
        Schema.builder()
            .addRowField("key", SIMPLE_CG_KEY_SCHEMA)
            .addIterableField("pc1", FieldType.row(CG_SCHEMA_1))
            .addIterableField("pc2", FieldType.row(CG_SCHEMA_1))
            .build();

    List<Row> expected =
        Lists.newArrayList(
            Row.withSchema(expectedSchema)
                .addValue(Row.withSchema(SIMPLE_CG_KEY_SCHEMA).addValues("user1", "us").build())
                .addIterable(
                    Lists.newArrayList(
                        Row.withSchema(CG_SCHEMA_1).addValues("user1", 1, "us").build(),
                        Row.withSchema(CG_SCHEMA_1).addValues("user1", 2, "us").build()))
                .addIterable(
                    Lists.newArrayList(
                        Row.withSchema(CG_SCHEMA_1).addValues("user1", 3, "us").build(),
                        Row.withSchema(CG_SCHEMA_1).addValues("user1", 4, "us").build()))
                .build(),
            Row.withSchema(expectedSchema)
                .addValue(Row.withSchema(SIMPLE_CG_KEY_SCHEMA).addValues("user1", "il").build())
                .addIterable(
                    Lists.newArrayList(
                        Row.withSchema(CG_SCHEMA_1).addValues("user1", 3, "il").build(),
                        Row.withSchema(CG_SCHEMA_1).addValues("user1", 4, "il").build()))
                .addIterable(
                    Lists.newArrayList(
                        Row.withSchema(CG_SCHEMA_1).addValues("user1", 5, "il").build(),
                        Row.withSchema(CG_SCHEMA_1).addValues("user1", 6, "il").build()))
                .build());

    assertEquals(expectedSchema, joined.getSchema());
    PAssert.that(joined).satisfies(actual -> containsJoinedFields(expected, actual));

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testBroadcastJoinWithNestedWidenedKeySchema() {
    Schema nonNullKeySchema = Schema.builder().addStringField("id").build();
    Schema nullableKeySchema = Schema.builder().addNullableStringField("id").build();
    Schema mainSchema =
        Schema.builder().addRowField("k", nonNullKeySchema).addInt32Field("v1").build();
    Schema sideSchema =
        Schema.builder().addRowField("k", nullableKeySchema).addStringField("v2").build();

    Row mainMatch =
        Row.withSchema(mainSchema)
            .addValues(Row.withSchema(nonNullKeySchema).addValues("a").build(), 10)
            .build();
    Row mainMiss =
        Row.withSchema(mainSchema)
            .addValues(Row.withSchema(nonNullKeySchema).addValues("missing").build(), 20)
            .build();
    Row sideMatch =
        Row.withSchema(sideSchema)
            .addValues(Row.withSchema(nullableKeySchema).addValues("a").build(), "matched")
            .build();

    PCollection<Row> mainPc =
        pipeline.apply("CreateMain", Create.of(mainMatch, mainMiss)).setRowSchema(mainSchema);
    PCollection<Row> sidePc =
        pipeline.apply("CreateSide", Create.of(sideMatch)).setRowSchema(sideSchema);

    // Direction 1: main has narrower (non-null) nested key, side has wider (nullable) nested key.
    PCollection<Row> joined =
        PCollectionTuple.of("main", mainPc)
            .and("side", sidePc)
            .apply(
                "JoinMainNarrow",
                CoGroup.join("main", By.fieldNames("k"))
                    .join("side", By.fieldNames("k").withSideInput())
                    .crossProductJoin());

    Schema expectedSchema =
        Schema.builder().addRowField("main", mainSchema).addRowField("side", sideSchema).build();
    assertEquals(expectedSchema, joined.getSchema());
    PAssert.that(joined)
        .containsInAnyOrder(Row.withSchema(expectedSchema).addValues(mainMatch, sideMatch).build());

    // Direction 2: side has narrower nested key while main has wider nested key.
    PCollection<Row> reversed =
        PCollectionTuple.of("main", sidePc)
            .and("side", mainPc)
            .apply(
                "JoinSideNarrow",
                CoGroup.join("main", By.fieldNames("k"))
                    .join("side", By.fieldNames("k").withSideInput())
                    .crossProductJoin());

    Schema reversedExpectedSchema =
        Schema.builder().addRowField("main", sideSchema).addRowField("side", mainSchema).build();
    assertEquals(reversedExpectedSchema, reversed.getSchema());
    PAssert.that(reversed)
        .containsInAnyOrder(
            Row.withSchema(reversedExpectedSchema).addValues(sideMatch, mainMatch).build());

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testBroadcastJoinUnboundedGlobalWindowAndTimestampPreservation() {
    // Unbounded main PCollection in GlobalWindow with default trigger joined against a bounded side
    // input with widened nested ROW key: must run map-side (never CoGroupByKey) and preserve exact
    // element timestamps.
    Schema mainKeySchema = Schema.builder().addStringField("id").build();
    Schema sideKeySchema = Schema.builder().addNullableStringField("id").build();
    Schema mainSchema =
        Schema.builder().addRowField("k", mainKeySchema).addInt32Field("v1").build();
    Schema sideSchema =
        Schema.builder().addRowField("k", sideKeySchema).addStringField("v2").build();

    Row m1 =
        Row.withSchema(mainSchema)
            .addValues(Row.withSchema(mainKeySchema).addValues("k1").build(), 1)
            .build();
    Row m2 =
        Row.withSchema(mainSchema)
            .addValues(Row.withSchema(mainKeySchema).addValues("k2").build(), 2)
            .build();
    Row s1 =
        Row.withSchema(sideSchema)
            .addValues(Row.withSchema(sideKeySchema).addValues("k1").build(), "s1")
            .build();
    Row s2 =
        Row.withSchema(sideSchema)
            .addValues(Row.withSchema(sideKeySchema).addValues("k2").build(), "s2")
            .build();

    Instant t1 = new Instant(1_000L);
    Instant t2 = new Instant(2_000L);
    TestStream<Row> stream =
        TestStream.create(SchemaCoder.of(mainSchema))
            .addElements(TimestampedValue.of(m1, t1), TimestampedValue.of(m2, t2))
            .advanceWatermarkToInfinity();

    PCollection<Row> mainPc = pipeline.apply("StreamMain", stream).setRowSchema(mainSchema);
    PCollection<Row> sidePc =
        pipeline.apply("CreateSide", Create.of(s1, s2)).setRowSchema(sideSchema);

    PCollection<Row> joined =
        PCollectionTuple.of("main", mainPc)
            .and("side", sidePc)
            .apply(
                CoGroup.join("main", By.fieldNames("k"))
                    .join("side", By.fieldNames("k").withSideInput())
                    .crossProductJoin());

    PCollection<KV<Long, String>> withTimestamps =
        joined.apply(ParDo.of(new ExtractTimestampAndSideV2()));

    PAssert.that(withTimestamps)
        .containsInAnyOrder(KV.of(t1.getMillis(), "s1"), KV.of(t2.getMillis(), "s2"));
    pipeline.run();
  }

  private static final class ExtractTimestampAndSideV2 extends DoFn<Row, KV<Long, String>> {
    @ProcessElement
    public void process(
        @Element Row row, @Timestamp Instant ts, OutputReceiver<KV<Long, String>> o) {
      o.output(KV.of(ts.getMillis(), row.getRow("side").getString("v2")));
    }
  }

  @Test
  @Category(NeedsRunner.class)
  public void testBroadcastJoinWithOneOfTypeNestedRowKey() {
    Schema mainInner = Schema.builder().addStringField("id").build();
    Schema sideInner = Schema.builder().addNullableStringField("id").build();
    OneOfType mainOneOf =
        OneOfType.create(
            Field.of("strCase", FieldType.STRING), Field.of("rowCase", FieldType.row(mainInner)));
    OneOfType sideOneOf =
        OneOfType.create(
            Field.of("strCase", FieldType.STRING), Field.of("rowCase", FieldType.row(sideInner)));

    Schema mainSchema =
        Schema.builder().addLogicalTypeField("k", mainOneOf).addInt32Field("v1").build();
    Schema sideSchema =
        Schema.builder().addLogicalTypeField("k", sideOneOf).addStringField("v2").build();

    Row mainRowCase =
        Row.withSchema(mainSchema)
            .addValues(
                mainOneOf.createValue("rowCase", Row.withSchema(mainInner).addValue("r1").build()),
                1)
            .build();
    Row mainStrCase =
        Row.withSchema(mainSchema).addValues(mainOneOf.createValue("strCase", "plain"), 2).build();
    Row sideRowCase =
        Row.withSchema(sideSchema)
            .addValues(
                sideOneOf.createValue("rowCase", Row.withSchema(sideInner).addValue("r1").build()),
                "matchedRow")
            .build();
    Row sideStrCase =
        Row.withSchema(sideSchema)
            .addValues(sideOneOf.createValue("strCase", "plain"), "matchedStr")
            .build();

    // Put side first so keySchema adopts sideOneOf (nullable inner row) while main has non-null.
    PCollection<Row> sidePc =
        pipeline.apply("CreateSide", Create.of(sideRowCase, sideStrCase).withRowSchema(sideSchema));
    PCollection<Row> mainPc =
        pipeline.apply("CreateMain", Create.of(mainRowCase, mainStrCase).withRowSchema(mainSchema));

    PCollection<Row> joined =
        PCollectionTuple.of("side", sidePc)
            .and("main", mainPc)
            .apply(
                CoGroup.join("side", By.fieldNames("k").withSideInput())
                    .join("main", By.fieldNames("k"))
                    .crossProductJoin());

    Schema expectedSchema =
        Schema.builder().addRowField("main", mainSchema).addRowField("side", sideSchema).build();
    assertEquals(expectedSchema, joined.getSchema());
    PAssert.that(joined)
        .containsInAnyOrder(
            Row.withSchema(expectedSchema).addValues(mainRowCase, sideRowCase).build(),
            Row.withSchema(expectedSchema).addValues(mainStrCase, sideStrCase).build());
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testFusedBroadcastJoinMainIndexOneAndPojo() {
    // Side tag "a_side" sorts before main tag "z_main" -> mainIndex == 1.
    PCollection<CgPojo> mainPojoPc =
        pipeline.apply(
            "CreateMainPojo", Create.of(new CgPojo("u1", 1, "us"), new CgPojo("u2", 2, "ca")));
    Row sideMatch1 = Row.withSchema(CG_SCHEMA_1).addValues("u1", 10, "us").build();
    Row sideMatch2 = Row.withSchema(CG_SCHEMA_1).addValues("u1", 11, "us").build();
    PCollection<Row> sidePc =
        pipeline.apply("CreateSide", Create.of(sideMatch1, sideMatch2)).setRowSchema(CG_SCHEMA_1);

    PCollection<Row> inner =
        PCollectionTuple.of("a_side", sidePc)
            .and("z_main", mainPojoPc)
            .apply(
                "InnerMainIdx1",
                CoGroup.join("a_side", By.fieldNames("user", "country").withSideInput())
                    .join("z_main", By.fieldNames("user", "country"))
                    .crossProductJoin());

    Schema innerSchema =
        Schema.builder()
            .addRowField("a_side", CG_SCHEMA_1)
            .addRowField("z_main", CG_SCHEMA_1)
            .build();
    Row mainRow1 = Row.withSchema(CG_SCHEMA_1).addValues("u1", 1, "us").build();
    Row mainRow2 = Row.withSchema(CG_SCHEMA_1).addValues("u2", 2, "ca").build();
    assertEquals(innerSchema, inner.getSchema());
    PAssert.that(inner)
        .containsInAnyOrder(
            Row.withSchema(innerSchema).addValues(sideMatch1, mainRow1).build(),
            Row.withSchema(innerSchema).addValues(sideMatch2, mainRow1).build());

    PCollection<Row> optionalSide =
        PCollectionTuple.of("a_side", sidePc)
            .and("z_main", mainPojoPc)
            .apply(
                "OptionalMainIdx1",
                CoGroup.join(
                        "a_side",
                        By.fieldNames("user", "country")
                            .withSideInput()
                            .withOptionalParticipation())
                    .join("z_main", By.fieldNames("user", "country"))
                    .crossProductJoin());

    Schema optionalSchema =
        Schema.builder()
            .addNullableRowField("a_side", CG_SCHEMA_1)
            .addRowField("z_main", CG_SCHEMA_1)
            .build();
    assertEquals(optionalSchema, optionalSide.getSchema());
    PAssert.that(optionalSide)
        .containsInAnyOrder(
            Row.withSchema(optionalSchema).addValues(sideMatch1, mainRow1).build(),
            Row.withSchema(optionalSchema).addValues(sideMatch2, mainRow1).build(),
            Row.withSchema(optionalSchema).addValues(null, mainRow2).build());

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testFusedBroadcastJoin3WayAllMainPositionsAndShortCircuit() {
    Schema s = Schema.builder().addStringField("k").addInt32Field("v").build();
    Row m1 = Row.withSchema(s).addValues("k1", 1).build();
    Row m2 = Row.withSchema(s).addValues("k2", 2).build();
    Row m3 = Row.withSchema(s).addValues("k3", 3).build();
    Row sA1 = Row.withSchema(s).addValues("k1", 10).build();
    Row sA2 = Row.withSchema(s).addValues("k1", 11).build();
    Row sA3 = Row.withSchema(s).addValues("k2", 12).build();
    Row sB1 = Row.withSchema(s).addValues("k1", 20).build();

    PCollection<Row> mainPc = pipeline.apply("Main", Create.of(m1, m2, m3)).setRowSchema(s);
    PCollection<Row> sideAPc = pipeline.apply("SideA", Create.of(sA1, sA2, sA3)).setRowSchema(s);
    PCollection<Row> sideBPc = pipeline.apply("SideB", Create.of(sB1)).setRowSchema(s);

    // 1. mainIndex == 0 ("a_main", "b_side" required, "c_side" optional):
    //    k1 matches both (2x1), k2 matches b_side only (optional c_side -> null), k3 misses b_side
    //    (required short-circuit).
    PCollection<Row> pos0 =
        PCollectionTuple.of("a_main", mainPc)
            .and("b_side", sideAPc)
            .and("c_side", sideBPc)
            .apply(
                "Pos0",
                CoGroup.join("a_main", By.fieldNames("k"))
                    .join("b_side", By.fieldNames("k").withSideInput())
                    .join("c_side", By.fieldNames("k").withSideInput().withOptionalParticipation())
                    .crossProductJoin());
    Schema pos0Schema =
        Schema.builder()
            .addRowField("a_main", s)
            .addRowField("b_side", s)
            .addNullableRowField("c_side", s)
            .build();
    assertEquals(pos0Schema, pos0.getSchema());
    PAssert.that(pos0)
        .containsInAnyOrder(
            Row.withSchema(pos0Schema).addValues(m1, sA1, sB1).build(),
            Row.withSchema(pos0Schema).addValues(m1, sA2, sB1).build(),
            Row.withSchema(pos0Schema).addValues(m2, sA3, null).build());

    // 2. mainIndex == 1 (middle: "a_side" optional, "b_main", "c_side" required -> tests probeOrder
    //    probing required c_side before optional a_side).
    PCollection<Row> pos1 =
        PCollectionTuple.of("a_side", sideBPc)
            .and("b_main", mainPc)
            .and("c_side", sideAPc)
            .apply(
                "Pos1",
                CoGroup.join(
                        "a_side", By.fieldNames("k").withSideInput().withOptionalParticipation())
                    .join("b_main", By.fieldNames("k"))
                    .join("c_side", By.fieldNames("k").withSideInput())
                    .crossProductJoin());
    Schema pos1Schema =
        Schema.builder()
            .addNullableRowField("a_side", s)
            .addRowField("b_main", s)
            .addRowField("c_side", s)
            .build();
    assertEquals(pos1Schema, pos1.getSchema());
    PAssert.that(pos1)
        .containsInAnyOrder(
            Row.withSchema(pos1Schema).addValues(sB1, m1, sA1).build(),
            Row.withSchema(pos1Schema).addValues(sB1, m1, sA2).build(),
            Row.withSchema(pos1Schema).addValues(null, m2, sA3).build());

    // 3. mainIndex == 2 (last: "a_side" required, "b_side" required, "c_main").
    PCollection<Row> pos2 =
        PCollectionTuple.of("a_side", sideAPc)
            .and("b_side", sideBPc)
            .and("c_main", mainPc)
            .apply(
                "Pos2",
                CoGroup.join("a_side", By.fieldNames("k").withSideInput())
                    .join("b_side", By.fieldNames("k").withSideInput())
                    .join("c_main", By.fieldNames("k"))
                    .crossProductJoin());
    Schema pos2Schema =
        Schema.builder()
            .addRowField("a_side", s)
            .addRowField("b_side", s)
            .addRowField("c_main", s)
            .build();
    assertEquals(pos2Schema, pos2.getSchema());
    PAssert.that(pos2)
        .containsInAnyOrder(
            Row.withSchema(pos2Schema).addValues(sA1, sB1, m1).build(),
            Row.withSchema(pos2Schema).addValues(sA2, sB1, m1).build());

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testSingleInputExpandedJoinRowAndPojo() {
    Row r1 = Row.withSchema(CG_SCHEMA_1).addValues("u1", 1, "us").build();
    PCollection<Row> singleRow =
        PCollectionTuple.of(
                "only", pipeline.apply("RowIn", Create.of(r1)).setRowSchema(CG_SCHEMA_1))
            .apply("ExpandRow", CoGroup.join(By.fieldNames("user")).crossProductJoin());
    Schema expectedSchema = Schema.builder().addRowField("only", CG_SCHEMA_1).build();
    assertEquals(expectedSchema, singleRow.getSchema());
    PAssert.that(singleRow)
        .containsInAnyOrder(Row.withSchema(expectedSchema).addValues(r1).build());

    PCollection<Row> singlePojo =
        PCollectionTuple.of("only", pipeline.apply("PojoIn", Create.of(new CgPojo("u1", 1, "us"))))
            .apply("ExpandPojo", CoGroup.join(By.fieldNames("user")).crossProductJoin());
    assertEquals(expectedSchema, singlePojo.getSchema());
    PAssert.that(singlePojo)
        .containsInAnyOrder(Row.withSchema(expectedSchema).addValues(r1).build());

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testBroadcastJoinEmptySideNullKeysAndFixedWindows() {
    Schema nullableKeyRowSchema =
        Schema.builder().addNullableStringField("k").addInt32Field("v").build();
    Row mNull = Row.withSchema(nullableKeyRowSchema).addValues(null, 1).build();
    Row mNonNull = Row.withSchema(nullableKeyRowSchema).addValues("a", 2).build();
    Row sNull = Row.withSchema(nullableKeyRowSchema).addValues(null, 10).build();

    // 1. Matching null keys on both main and side inputs.
    PCollection<Row> nullKeyJoin =
        PCollectionTuple.of(
                "main",
                pipeline
                    .apply("NullMain", Create.of(mNull, mNonNull))
                    .setRowSchema(nullableKeyRowSchema))
            .and(
                "side",
                pipeline.apply("NullSide", Create.of(sNull)).setRowSchema(nullableKeyRowSchema))
            .apply(
                "NullKeyBroadcast",
                CoGroup.join("main", By.fieldNames("k"))
                    .join("side", By.fieldNames("k").withSideInput())
                    .crossProductJoin());
    Schema pairSchema =
        Schema.builder()
            .addRowField("main", nullableKeyRowSchema)
            .addRowField("side", nullableKeyRowSchema)
            .build();
    PAssert.that(nullKeyJoin)
        .containsInAnyOrder(Row.withSchema(pairSchema).addValues(mNull, sNull).build());

    // 2. Empty side input with required (0 outputs) and optional ((main, null)) broadcast joins.
    PCollection<Row> mainRows =
        pipeline.apply("NonEmptyMain", Create.of(mNonNull)).setRowSchema(nullableKeyRowSchema);
    PCollection<Row> emptySide =
        pipeline
            .apply("EmptySide", Create.empty(SchemaCoder.of(nullableKeyRowSchema)))
            .setRowSchema(nullableKeyRowSchema);
    PCollection<Row> emptyInner =
        PCollectionTuple.of("main", mainRows)
            .and("side", emptySide)
            .apply(
                "EmptySideInner",
                CoGroup.join("main", By.fieldNames("k"))
                    .join("side", By.fieldNames("k").withSideInput())
                    .crossProductJoin());
    PAssert.that(emptyInner).empty();

    PCollection<Row> emptyOptional =
        PCollectionTuple.of("main", mainRows)
            .and("side", emptySide)
            .apply(
                "EmptySideOpt",
                CoGroup.join("main", By.fieldNames("k"))
                    .join("side", By.fieldNames("k").withSideInput().withOptionalParticipation())
                    .crossProductJoin());
    Schema optPairSchema =
        Schema.builder()
            .addRowField("main", nullableKeyRowSchema)
            .addNullableRowField("side", nullableKeyRowSchema)
            .build();
    PAssert.that(emptyOptional)
        .containsInAnyOrder(Row.withSchema(optPairSchema).addValues(mNonNull, null).build());

    // 3. FixedWindows per-window side-input isolation (verifies BoundedWindow cache resets across
    //    windows in FusedExpandBroadcastJoin).
    Row mw1 = Row.withSchema(nullableKeyRowSchema).addValues("k", 1).build();
    Row mw2 = Row.withSchema(nullableKeyRowSchema).addValues("k", 2).build();
    Row sw1 = Row.withSchema(nullableKeyRowSchema).addValues("k", 100).build();
    Row sw2 = Row.withSchema(nullableKeyRowSchema).addValues("k", 200).build();

    PCollection<Row> windowedMain =
        pipeline
            .apply(
                "WinMain",
                Create.timestamped(
                        TimestampedValue.of(mw1, new Instant(1_000L)),
                        TimestampedValue.of(mw2, new Instant(15_000L)))
                    .withCoder(SchemaCoder.of(nullableKeyRowSchema)))
            .setRowSchema(nullableKeyRowSchema)
            .apply("WinMainFixed", Window.into(FixedWindows.of(Duration.standardSeconds(10))));
    PCollection<Row> windowedSide =
        pipeline
            .apply(
                "WinSide",
                Create.timestamped(
                        TimestampedValue.of(sw1, new Instant(2_000L)),
                        TimestampedValue.of(sw2, new Instant(16_000L)))
                    .withCoder(SchemaCoder.of(nullableKeyRowSchema)))
            .setRowSchema(nullableKeyRowSchema)
            .apply("WinSideFixed", Window.into(FixedWindows.of(Duration.standardSeconds(10))));

    PCollection<Row> windowedJoin =
        PCollectionTuple.of("main", windowedMain)
            .and("side", windowedSide)
            .apply(
                "WinBroadcast",
                CoGroup.join("main", By.fieldNames("k"))
                    .join("side", By.fieldNames("k").withSideInput())
                    .crossProductJoin());
    PAssert.that(windowedJoin)
        .containsInAnyOrder(
            Row.withSchema(pairSchema).addValues(mw1, sw1).build(),
            Row.withSchema(pairSchema).addValues(mw2, sw2).build());

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testMixedMainSideCoGroupAndUnmatchedUnexpandedAndEmptySides() {
    Schema s = Schema.builder().addStringField("k").addInt32Field("v").build();
    Row a1 = Row.withSchema(s).addValues("k1", 1).build();
    Row a2 = Row.withSchema(s).addValues("k2", 2).build();
    Row b1 = Row.withSchema(s).addValues("k1", 10).build();
    Row b2 = Row.withSchema(s).addValues("k2", 20).build();
    Row c1 = Row.withSchema(s).addValues("k1", 100).build();

    PCollection<Row> pcA = pipeline.apply("CreateA", Create.of(a1, a2)).setRowSchema(s);
    PCollection<Row> pcB = pipeline.apply("CreateB", Create.of(b1, b2)).setRowSchema(s);
    PCollection<Row> pcC = pipeline.apply("CreateC", Create.of(c1)).setRowSchema(s);

    // 1. 3-way expanded CoGroupByKey with 2 main inputs + 1 side input (side sorts first as
    //    "a_side", testing ConvertCoGbkResultWithSideInputs + probeOrder + missing side
    // short-circuit).
    PCollection<Row> mixed3Way =
        PCollectionTuple.of("a_side", pcC)
            .and("b_main", pcA)
            .and("c_main", pcB)
            .apply(
                "Mixed3Way",
                CoGroup.join("a_side", By.fieldNames("k").withSideInput())
                    .join("b_main", By.fieldNames("k"))
                    .join("c_main", By.fieldNames("k"))
                    .crossProductJoin());
    Schema mixed3Schema =
        Schema.builder()
            .addRowField("a_side", s)
            .addRowField("b_main", s)
            .addRowField("c_main", s)
            .build();
    assertEquals(mixed3Schema, mixed3Way.getSchema());
    PAssert.that(mixed3Way)
        .containsInAnyOrder(Row.withSchema(mixed3Schema).addValues(c1, a1, b1).build());

    // 2. Unexpanded CoGroup with 1 main + 1 side where key "k2" has no match in side -> emptyList.
    PCollection<Row> unexpandedSide =
        PCollectionTuple.of("main", pcA)
            .and("side", pcC)
            .apply(
                "UnexpandedSide",
                CoGroup.join("main", By.fieldNames("k"))
                    .join("side", By.fieldNames("k").withSideInput()));
    Schema keySchema = Schema.builder().addStringField("k").build();
    Schema unexpSchema =
        Schema.builder()
            .addRowField("key", keySchema)
            .addIterableField("main", FieldType.row(s))
            .addIterableField("side", FieldType.row(s))
            .build();
    List<Row> expectedUnexp =
        Lists.newArrayList(
            Row.withSchema(unexpSchema)
                .addValue(Row.withSchema(keySchema).addValue("k1").build())
                .addIterable(ImmutableList.of(a1))
                .addIterable(ImmutableList.of(c1))
                .build(),
            Row.withSchema(unexpSchema)
                .addValue(Row.withSchema(keySchema).addValue("k2").build())
                .addIterable(ImmutableList.of(a2))
                .addIterable(ImmutableList.of())
                .build());
    assertEquals(unexpSchema, unexpandedSide.getSchema());
    PAssert.that(unexpandedSide).satisfies(actual -> containsJoinedFields(expectedUnexp, actual));

    // 3. 2-way expanded CoGroup with empty right side across inner, left-outer, and full-outer.
    PCollection<Row> emptyPc =
        pipeline.apply("EmptyRight", Create.empty(SchemaCoder.of(s))).setRowSchema(s);
    PCollection<Row> emptyInner =
        PCollectionTuple.of("l", pcA)
            .and("r", emptyPc)
            .apply("Empty2WayInner", CoGroup.join(By.fieldNames("k")).crossProductJoin());
    PAssert.that(emptyInner).empty();

    PCollection<Row> emptyLeftOuter =
        PCollectionTuple.of("l", pcA)
            .and("r", emptyPc)
            .apply(
                "Empty2WayLeftOuter",
                CoGroup.join("l", By.fieldNames("k"))
                    .join("r", By.fieldNames("k").withOptionalParticipation())
                    .crossProductJoin());
    Schema leftOuterSchema =
        Schema.builder().addRowField("l", s).addNullableRowField("r", s).build();
    PAssert.that(emptyLeftOuter)
        .containsInAnyOrder(
            Row.withSchema(leftOuterSchema).addValues(a1, null).build(),
            Row.withSchema(leftOuterSchema).addValues(a2, null).build());

    PCollection<Row> emptyFullOuter =
        PCollectionTuple.of("l", pcA)
            .and("r", emptyPc)
            .apply(
                "Empty2WayFullOuter",
                CoGroup.join("l", By.fieldNames("k").withOptionalParticipation())
                    .join("r", By.fieldNames("k").withOptionalParticipation())
                    .crossProductJoin());
    Schema fullOuterSchema =
        Schema.builder().addNullableRowField("l", s).addNullableRowField("r", s).build();
    PAssert.that(emptyFullOuter)
        .containsInAnyOrder(
            Row.withSchema(fullOuterSchema).addValues(a1, null).build(),
            Row.withSchema(fullOuterSchema).addValues(a2, null).build());

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testFixedWindowsMultiSideBroadcastAndMixedCoGroup() {
    // Exercises WindowSideMapCache.getSlot array invalidation across FixedWindows boundaries for
    // both 3-way FusedExpandBroadcastJoin and 3-way ConvertCoGbkResultWithSideInputs.
    Schema s = Schema.builder().addStringField("k").addInt32Field("v").build();
    Row m1 = Row.withSchema(s).addValues("k", 1).build();
    Row m2 = Row.withSchema(s).addValues("k", 2).build();
    Row sA1 = Row.withSchema(s).addValues("k", 10).build();
    Row sA2 = Row.withSchema(s).addValues("k", 20).build();
    Row sB1 = Row.withSchema(s).addValues("k", 100).build();
    Row sB2 = Row.withSchema(s).addValues("k", 200).build();

    Window<Row> fixed10s = Window.into(FixedWindows.of(Duration.standardSeconds(10)));
    PCollection<Row> winMain =
        pipeline
            .apply(
                "Win3Main",
                Create.timestamped(
                        TimestampedValue.of(m1, new Instant(1_000L)),
                        TimestampedValue.of(m2, new Instant(15_000L)))
                    .withCoder(SchemaCoder.of(s)))
            .setRowSchema(s)
            .apply("Win3MainFixed", fixed10s);
    PCollection<Row> winSideA =
        pipeline
            .apply(
                "Win3SideA",
                Create.timestamped(
                        TimestampedValue.of(sA1, new Instant(2_000L)),
                        TimestampedValue.of(sA2, new Instant(16_000L)))
                    .withCoder(SchemaCoder.of(s)))
            .setRowSchema(s)
            .apply("Win3SideAFixed", fixed10s);
    PCollection<Row> winSideB =
        pipeline
            .apply(
                "Win3SideB",
                Create.timestamped(
                        TimestampedValue.of(sB1, new Instant(3_000L)),
                        TimestampedValue.of(sB2, new Instant(17_000L)))
                    .withCoder(SchemaCoder.of(s)))
            .setRowSchema(s)
            .apply("Win3SideBFixed", fixed10s);

    Schema triSchema =
        Schema.builder().addRowField("a", s).addRowField("b", s).addRowField("c", s).build();

    PCollection<Row> broadcast3 =
        PCollectionTuple.of("a", winMain)
            .and("b", winSideA)
            .and("c", winSideB)
            .apply(
                "WinBroadcast3Way",
                CoGroup.join("a", By.fieldNames("k"))
                    .join("b", By.fieldNames("k").withSideInput())
                    .join("c", By.fieldNames("k").withSideInput())
                    .crossProductJoin());
    PAssert.that(broadcast3)
        .containsInAnyOrder(
            Row.withSchema(triSchema).addValues(m1, sA1, sB1).build(),
            Row.withSchema(triSchema).addValues(m2, sA2, sB2).build());

    PCollection<Row> mixed3 =
        PCollectionTuple.of("a", winMain)
            .and("b", winSideA)
            .and("c", winSideB)
            .apply(
                "WinMixed3Way",
                CoGroup.join("a", By.fieldNames("k"))
                    .join("b", By.fieldNames("k"))
                    .join("c", By.fieldNames("k").withSideInput())
                    .crossProductJoin());
    PAssert.that(mixed3)
        .containsInAnyOrder(
            Row.withSchema(triSchema).addValues(m1, sA1, sB1).build(),
            Row.withSchema(triSchema).addValues(m2, sA2, sB2).build());

    pipeline.run();
  }

  private static Iterable<Row> countingLazyIterable(List<Row> backing, AtomicInteger iterCalls) {
    return new Iterable<Row>() {
      @Override
      public Iterator<Row> iterator() {
        iterCalls.incrementAndGet();
        return backing.iterator();
      }
    };
  }

  private static DoFn.OutputReceiver<Row> collectingReceiver(List<Row> out) {
    return new DoFn.OutputReceiver<Row>() {
      @Override
      public OutputBuilder<Row> builder(Row value) {
        throw new UnsupportedOperationException();
      }

      @Override
      public void output(Row output) {
        out.add(output);
      }

      @Override
      public void outputWithTimestamp(Row output, Instant timestamp) {
        out.add(output);
      }
    };
  }

  @Test
  public void testEmit2WayNonRandomAccessAndBothLazySingletonPeeling() {
    Schema elemSchema = Schema.builder().addInt32Field("v").build();
    Schema pairSchema =
        Schema.builder().addRowField("l", elemSchema).addRowField("r", elemSchema).build();
    Row l1 = Row.withSchema(elemSchema).addValue(1).build();
    Row l2 = Row.withSchema(elemSchema).addValue(2).build();
    Row r10 = Row.withSchema(elemSchema).addValue(10).build();
    Row r20 = Row.withSchema(elemSchema).addValue(20).build();
    Row r30 = Row.withSchema(elemSchema).addValue(30).build();

    // 1. ArrayDeque (Collection, non-RandomAccess) + lazy non-Collection (streams lazy once).
    AtomicInteger lazyRCalls = new AtomicInteger();
    List<Row> out1 = new ArrayList<>();
    CoGroup.emit2Way(
        new ArrayDeque<>(Arrays.asList(l1, l2)),
        countingLazyIterable(Arrays.asList(r10, r20), lazyRCalls),
        pairSchema,
        collectingReceiver(out1));
    assertEquals(1, lazyRCalls.get());
    assertThat(
        out1,
        containsInAnyOrder(
            Row.withSchema(pairSchema).addValues(l1, r10).build(),
            Row.withSchema(pairSchema).addValues(l1, r20).build(),
            Row.withSchema(pairSchema).addValues(l2, r10).build(),
            Row.withSchema(pairSchema).addValues(l2, r20).build()));

    // 2. Lazy left + ArrayList right (streams lazy left once).
    AtomicInteger lazyLCalls = new AtomicInteger();
    List<Row> out2 = new ArrayList<>();
    CoGroup.emit2Way(
        countingLazyIterable(Arrays.asList(l1, l2), lazyLCalls),
        Arrays.asList(r10, r20),
        pairSchema,
        collectingReceiver(out2));
    assertEquals(1, lazyLCalls.get());
    assertEquals(4, out2.size());

    // 3. Both lazy, skewed N x 1: peels singleton r1 so each side is iterated exactly once.
    AtomicInteger lCallsNx1 = new AtomicInteger();
    AtomicInteger rCallsNx1 = new AtomicInteger();
    List<Row> outNx1 = new ArrayList<>();
    CoGroup.emit2Way(
        countingLazyIterable(Arrays.asList(l1, l2), lCallsNx1),
        countingLazyIterable(Collections.singletonList(r10), rCallsNx1),
        pairSchema,
        collectingReceiver(outNx1));
    assertEquals(1, lCallsNx1.get());
    assertEquals(1, rCallsNx1.get());
    assertEquals(
        Arrays.asList(
            Row.withSchema(pairSchema).addValues(l1, r10).build(),
            Row.withSchema(pairSchema).addValues(l2, r10).build()),
        outNx1);

    // 4. Both lazy, skewed 1 x N: peels first0 & reuses open it1 so each side is iterated once.
    AtomicInteger lCalls1xN = new AtomicInteger();
    AtomicInteger rCalls1xN = new AtomicInteger();
    List<Row> out1xN = new ArrayList<>();
    CoGroup.emit2Way(
        countingLazyIterable(Collections.singletonList(l1), lCalls1xN),
        countingLazyIterable(Arrays.asList(r10, r20, r30), rCalls1xN),
        pairSchema,
        collectingReceiver(out1xN));
    assertEquals(1, lCalls1xN.get());
    assertEquals(1, rCalls1xN.get());
    assertEquals(
        Arrays.asList(
            Row.withSchema(pairSchema).addValues(l1, r10).build(),
            Row.withSchema(pairSchema).addValues(l1, r20).build(),
            Row.withSchema(pairSchema).addValues(l1, r30).build()),
        out1xN);

    // 5. Both lazy, M x N (2 x 2).
    List<Row> outMxN = new ArrayList<>();
    CoGroup.emit2Way(
        countingLazyIterable(Arrays.asList(l1, l2), new AtomicInteger()),
        countingLazyIterable(Arrays.asList(r10, r20), new AtomicInteger()),
        pairSchema,
        collectingReceiver(outMxN));
    assertThat(
        outMxN,
        containsInAnyOrder(
            Row.withSchema(pairSchema).addValues(l1, r10).build(),
            Row.withSchema(pairSchema).addValues(l1, r20).build(),
            Row.withSchema(pairSchema).addValues(l2, r10).build(),
            Row.withSchema(pairSchema).addValues(l2, r20).build()));
  }

  @Test
  public void testBuildIterOrderAndEmitCrossProductWithLazyIterable() {
    Schema elemSchema = Schema.builder().addInt32Field("v").build();
    Schema triSchema =
        Schema.builder()
            .addRowField("a", elemSchema)
            .addRowField("b", elemSchema)
            .addRowField("c", elemSchema)
            .build();
    Row a1 = Row.withSchema(elemSchema).addValue(1).build();
    Row a2 = Row.withSchema(elemSchema).addValue(2).build();
    Row b1 = Row.withSchema(elemSchema).addValue(10).build();
    Row c1 = Row.withSchema(elemSchema).addValue(100).build();
    Row c2 = Row.withSchema(elemSchema).addValue(200).build();

    int[] baseOrder = new int[] {0, 1, 2};
    @SuppressWarnings({"unchecked", "rawtypes"})
    Iterable<Row>[] allCollections =
        new Iterable[] {
          Collections.singletonList(a1),
          Collections.singletonList(b1),
          Collections.singletonList(c1)
        };
    assertSame(baseOrder, CoGroup.buildIterOrder(baseOrder, allCollections));

    AtomicInteger lazyCCalls = new AtomicInteger();
    @SuppressWarnings({"unchecked", "rawtypes"})
    Iterable<Row>[] mixed =
        new Iterable[] {
          Arrays.asList(a1, a2),
          new ArrayDeque<>(Collections.singletonList(b1)),
          countingLazyIterable(Arrays.asList(c1, c2), lazyCCalls)
        };
    int[] iterOrder = CoGroup.buildIterOrder(baseOrder, mixed);
    assertArrayEquals(new int[] {2, 0, 1}, iterOrder);

    List<Row> out = new ArrayList<>();
    CoGroup.emitCrossProduct(
        0, iterOrder, new Object[3], mixed, triSchema, collectingReceiver(out));
    assertEquals(1, lazyCCalls.get());
    assertThat(
        out,
        containsInAnyOrder(
            Row.withSchema(triSchema).addValues(a1, b1, c1).build(),
            Row.withSchema(triSchema).addValues(a1, b1, c2).build(),
            Row.withSchema(triSchema).addValues(a2, b1, c1).build(),
            Row.withSchema(triSchema).addValues(a2, b1, c2).build()));
  }

  @Test
  public void testNeedsNestedKeyRestampAndRestampRowForArrayAndMap() {
    Schema narrowInner = Schema.builder().addStringField("id").build();
    Schema wideInner = Schema.builder().addNullableStringField("id").build();

    // Primitive ARRAY nullability widening does NOT require nested Row re-stamping.
    Schema primNarrow = Schema.builder().addArrayField("a", FieldType.STRING).build();
    Schema primWide =
        Schema.builder().addArrayField("a", FieldType.STRING.withNullable(true)).build();
    assertFalse(CoGroup.needsNestedKeyRestamp(primNarrow, primWide));

    // ARRAY<ROW> and MAP<STRING, ROW> with widened inner ROW require re-stamping.
    Schema srcContainerKey =
        Schema.builder()
            .addArrayField("arr", FieldType.row(narrowInner))
            .addMapField("mp", FieldType.STRING, FieldType.row(narrowInner))
            .build();
    Schema tgtContainerKey =
        Schema.builder()
            .addArrayField("arr", FieldType.row(wideInner))
            .addMapField("mp", FieldType.STRING, FieldType.row(wideInner))
            .build();
    assertTrue(CoGroup.needsNestedKeyRestamp(srcContainerKey, tgtContainerKey));

    Row narrowElem = Row.withSchema(narrowInner).addValue("x").build();
    Row wideElem = Row.withSchema(wideInner).addValue("x").build();
    Row srcRow =
        Row.withSchema(srcContainerKey)
            .addValues(Collections.singletonList(narrowElem), ImmutableMap.of("k", narrowElem))
            .build();
    Row expectedRow =
        Row.withSchema(tgtContainerKey)
            .addValues(Collections.singletonList(wideElem), ImmutableMap.of("k", wideElem))
            .build();

    Row stamped = CoGroup.restampRow(srcRow, tgtContainerKey);
    assertEquals(expectedRow, stamped);
    assertEquals(wideInner, ((List<Row>) stamped.getValue("arr")).get(0).getSchema());
    assertEquals(wideInner, ((Map<String, Row>) stamped.getValue("mp")).get("k").getSchema());
  }

  private static Void containsJoinedFields(List<Row> expected, Iterable<Row> actual) {
    List<Matcher<? super Row>> matchers = Lists.newArrayList();
    for (Row row : expected) {
      List<Matcher> fieldMatchers = Lists.newArrayList();
      Schema schema = row.getSchema();
      fieldMatchers.add(
          new RowFieldMatcherIterableFieldAnyOrder(row.getSchema(), 0, row.getRow(0)));
      for (int i = 1; i < schema.getFieldCount(); ++i) {
        assertEquals(TypeName.ITERABLE, schema.getField(i).getType().getTypeName());
        fieldMatchers.add(
            new RowFieldMatcherIterableFieldAnyOrder(row.getSchema(), i, row.getIterable(i)));
      }
      matchers.add(allOf(fieldMatchers.toArray(new Matcher[0])));
    }
    assertThat(actual, containsInAnyOrder(matchers.toArray(new Matcher[0])));
    return null;
  }
}
