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
package org.apache.beam.sdk.values;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.schemas.FieldValueGetter;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.PassThroughLogicalType;
import org.apache.beam.sdk.util.SerializableUtils;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Unit tests for {@link RowWithGettersCachePlan} and its integration with {@link RowWithGetters}.
 */
@RunWith(JUnit4.class)
public class RowWithGettersCachePlanTest {

  private static class StringPassThroughLogicalType extends PassThroughLogicalType<String> {
    StringPassThroughLogicalType() {
      super("test_pass_through", FieldType.STRING, "", FieldType.STRING);
    }
  }

  @Test
  public void testEmptyAndNonContainerSchemas() {
    Schema empty = Schema.builder().build();
    RowWithGettersCachePlan emptyPlan = empty.getRowWithGettersCachePlan();
    assertFalse(emptyPlan.hasCacheableFields());
    assertEquals(0, emptyPlan.getCacheSlotCount());
    assertThrows(IndexOutOfBoundsException.class, () -> emptyPlan.getCacheSlot(0));

    Schema nested = Schema.builder().addInt32Field("x").build();
    Schema noContainers =
        Schema.builder()
            .addInt32Field("i")
            .addStringField("s")
            .addRowField("r", nested)
            .addLogicalTypeField("l", new StringPassThroughLogicalType())
            .build();
    RowWithGettersCachePlan plan = noContainers.getRowWithGettersCachePlan();
    assertFalse(plan.hasCacheableFields());
    assertEquals(0, plan.getCacheSlotCount());
    for (int i = 0; i < noContainers.getFieldCount(); i++) {
      assertEquals(-1, plan.getCacheSlot(i));
    }
    assertThrows(IndexOutOfBoundsException.class, () -> plan.getCacheSlot(-1));
    assertThrows(
        IndexOutOfBoundsException.class, () -> plan.getCacheSlot(noContainers.getFieldCount()));
  }

  @Test
  public void testWideSchemaLowAndHighContainers() {
    Schema.Builder builder = Schema.builder();
    for (int i = 0; i < 300; i++) {
      if (i == 0) {
        builder.addArrayField("f" + i, FieldType.STRING);
      } else if (i == 5) {
        builder.addIterableField("f" + i, FieldType.INT64);
      } else if (i == 63) {
        builder.addMapField("f" + i, FieldType.STRING, FieldType.INT32);
      } else if (i == 64) {
        builder.addArrayField("f" + i, FieldType.INT32);
      } else if (i == 250) {
        builder.addMapField("f" + i, FieldType.STRING, FieldType.STRING);
      } else {
        builder.addInt32Field("f" + i);
      }
    }
    Schema schema = builder.build();
    for (Schema s : Arrays.asList(schema, SerializableUtils.clone(schema))) {
      RowWithGettersCachePlan plan = s.getRowWithGettersCachePlan();
      assertTrue(plan.hasCacheableFields());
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
  }

  @Test
  public void testWideSchemaContainersOnlyBelow64() {
    Schema.Builder builder = Schema.builder();
    for (int i = 0; i < 100; i++) {
      if (i == 10) {
        builder.addArrayField("f" + i, FieldType.STRING);
      } else {
        builder.addInt32Field("f" + i);
      }
    }
    Schema schema = builder.build();
    RowWithGettersCachePlan plan = schema.getRowWithGettersCachePlan();
    assertTrue(plan.hasCacheableFields());
    assertEquals(1, plan.getCacheSlotCount());
    assertEquals(0, plan.getCacheSlot(10));
    assertEquals(-1, plan.getCacheSlot(64));
    assertEquals(-1, plan.getCacheSlot(99));
  }

  @Test
  public void testRowWithGettersCachesContainersAndNullsOnly() {
    Schema schema =
        Schema.builder()
            .addInt32Field("scalar")
            .addArrayField("items", FieldType.STRING)
            .addNullableMapField("nullableMap", FieldType.STRING, FieldType.INT32)
            .build();

    AtomicInteger scalarCalls = new AtomicInteger();
    AtomicInteger arrayCalls = new AtomicInteger();
    AtomicInteger nullableMapCalls = new AtomicInteger();

    FieldValueGetter<@NonNull Object, Object> scalarGetter =
        new FieldValueGetter<@NonNull Object, Object>() {
          @Override
          public Object get(@NonNull Object object) {
            return scalarCalls.incrementAndGet();
          }

          @Override
          public String name() {
            return "scalar";
          }
        };
    FieldValueGetter<@NonNull Object, Object> arrayGetter =
        new FieldValueGetter<@NonNull Object, Object>() {
          @Override
          public Object get(@NonNull Object object) {
            arrayCalls.incrementAndGet();
            return Collections.singletonList("v");
          }

          @Override
          public String name() {
            return "items";
          }
        };
    FieldValueGetter<@NonNull Object, Object> nullableMapGetter =
        new FieldValueGetter<@NonNull Object, Object>() {
          @Override
          public @Nullable Object get(@NonNull Object object) {
            nullableMapCalls.incrementAndGet();
            return null;
          }

          @Override
          public String name() {
            return "nullableMap";
          }
        };

    List<FieldValueGetter<@NonNull Object, Object>> getters =
        Arrays.asList(scalarGetter, arrayGetter, nullableMapGetter);
    Row row =
        Row.withFieldValueGetters(schema, getters, new Object(), TypeDescriptor.of(Object.class));

    // Scalar fields are not cached.
    assertEquals(Integer.valueOf(1), row.getInt32(0));
    assertEquals(Integer.valueOf(2), row.getInt32(0));
    assertEquals(2, scalarCalls.get());

    // Container fields are cached on first read and return the same reference thereafter.
    Collection<String> firstArray = row.getArray(1);
    Collection<String> secondArray = row.getArray(1);
    assertSame(firstArray, secondArray);
    assertEquals(1, arrayCalls.get());

    // Nullable container fields returning null are also cached (via NULL_SENTINEL).
    assertNull(row.getMap(2));
    assertNull(row.getMap(2));
    assertEquals(1, nullableMapCalls.get());
  }
}
