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

import java.io.Serializable;
import java.util.Objects;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.testing.NeedsRunner;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.UsesSchema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link WithKeys}. */
@RunWith(JUnit4.class)
@Category(UsesSchema.class)
public class WithKeysTest implements Serializable {
  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @DefaultSchema(JavaFieldSchema.class)
  public static class SamplePojo implements Serializable {
    public String key;
    public int value;

    public SamplePojo() {}

    public SamplePojo(String key, int value) {
      this.key = key;
      this.value = value;
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof SamplePojo)) {
        return false;
      }
      SamplePojo that = (SamplePojo) o;
      return value == that.value && Objects.equals(key, that.key);
    }

    @Override
    public int hashCode() {
      return Objects.hash(key, value);
    }
  }

  @Test
  @Category(NeedsRunner.class)
  public void testWithKeysRowSingleAndMultiField() {
    Schema schema =
        Schema.builder().addStringField("k1").addInt32Field("k2").addStringField("payload").build();
    Row r1 = Row.withSchema(schema).addValues("a", 1, "p1").build();
    Row r2 = Row.withSchema(schema).addValues("b", 2, "p2").build();

    PCollection<Row> rows = pipeline.apply(Create.of(r1, r2).withRowSchema(schema));

    PCollection<KV<Row, Row>> singleKey =
        rows.apply("singleKey", WithKeys.of(FieldAccessDescriptor.withFieldNames("k1")));
    Schema singleKeySchema = Schema.builder().addStringField("k1").build();
    PAssert.that(singleKey)
        .containsInAnyOrder(
            KV.of(Row.withSchema(singleKeySchema).addValue("a").build(), r1),
            KV.of(Row.withSchema(singleKeySchema).addValue("b").build(), r2));

    PCollection<KV<Row, Row>> multiKey =
        rows.apply("multiKey", WithKeys.of(FieldAccessDescriptor.withFieldNames("k2", "k1")));
    Schema multiKeySchema = Schema.builder().addInt32Field("k2").addStringField("k1").build();
    PAssert.that(multiKey)
        .containsInAnyOrder(
            KV.of(Row.withSchema(multiKeySchema).addValues(1, "a").build(), r1),
            KV.of(Row.withSchema(multiKeySchema).addValues(2, "b").build(), r2));

    PCollection<KV<Row, Row>> allKey =
        rows.apply("allKey", WithKeys.of(FieldAccessDescriptor.withAllFields()));
    PAssert.that(allKey).containsInAnyOrder(KV.of(r1, r1), KV.of(r2, r2));

    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testWithKeysRowNestedNullablePath() {
    Schema nestedSchema = Schema.builder().addNullableStringField("id").build();
    Schema outerSchema =
        Schema.builder().addNullableRowField("nested", nestedSchema).addInt32Field("v").build();
    Row r1 =
        Row.withSchema(outerSchema)
            .addValues(Row.withSchema(nestedSchema).addValue("k1").build(), 10)
            .build();
    Row r2 = Row.withSchema(outerSchema).addValues(null, 20).build();

    PCollection<KV<Row, Row>> keyed =
        pipeline
            .apply(Create.of(r1, r2).withRowSchema(outerSchema))
            .apply(WithKeys.of(FieldAccessDescriptor.withFieldNames("nested.id")));

    Schema keySchema = Schema.builder().addNullableStringField("id").build();
    PAssert.that(keyed)
        .containsInAnyOrder(
            KV.of(Row.withSchema(keySchema).addValue("k1").build(), r1),
            KV.of(Row.withSchema(keySchema).addValue(null).build(), r2));
    pipeline.run();
  }

  @Test
  @Category(NeedsRunner.class)
  public void testWithKeysPojoInput() {
    SamplePojo p1 = new SamplePojo("alpha", 1);
    SamplePojo p2 = new SamplePojo("beta", 2);

    PCollection<KV<Row, SamplePojo>> keyed =
        pipeline
            .apply(Create.of(p1, p2))
            .apply(WithKeys.of(FieldAccessDescriptor.withFieldNames("key")));

    Schema keySchema = Schema.builder().addStringField("key").build();
    PAssert.that(keyed)
        .containsInAnyOrder(
            KV.of(Row.withSchema(keySchema).addValue("alpha").build(), p1),
            KV.of(Row.withSchema(keySchema).addValue("beta").build(), p2));
    pipeline.run();
  }
}
