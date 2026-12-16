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
package org.apache.beam.sdk.schemas.utils;

import static org.apache.beam.sdk.schemas.utils.TestPOJOs.JAVA_TIME_POJO_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestPOJOs.NESTED_ARRAY_POJO_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestPOJOs.NESTED_COLLECTION_POJO_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestPOJOs.NESTED_MAP_POJO_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestPOJOs.NESTED_POJO_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestPOJOs.NESTED_POJO_WITH_SIMPLE_POJO_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestPOJOs.POJO_WITH_BOXED_FIELDS_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestPOJOs.PRIMITIVE_ARRAY_POJO_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestPOJOs.PRIMITIVE_MAP_POJO_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestPOJOs.SIMPLE_POJO_SCHEMA;
import static org.apache.beam.sdk.util.ByteBuddyUtils.getClassLoadingStrategy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.dynamic.DynamicType;
import net.bytebuddy.implementation.MethodCall;
import org.apache.beam.sdk.schemas.FieldValueGetter;
import org.apache.beam.sdk.schemas.JavaFieldSchema.JavaFieldTypeSupplier;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.TypeName;
import org.apache.beam.sdk.schemas.SchemaUserTypeCreator;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.DefaultTypeConversionsFactory;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.DirectLogicalTypeGetter;
import org.apache.beam.sdk.schemas.utils.TestPOJOs.JavaTimePOJO;
import org.apache.beam.sdk.schemas.utils.TestPOJOs.NestedArrayPOJO;
import org.apache.beam.sdk.schemas.utils.TestPOJOs.NestedCollectionPOJO;
import org.apache.beam.sdk.schemas.utils.TestPOJOs.NestedMapPOJO;
import org.apache.beam.sdk.schemas.utils.TestPOJOs.NestedPOJO;
import org.apache.beam.sdk.schemas.utils.TestPOJOs.POJOWithBoxedFields;
import org.apache.beam.sdk.schemas.utils.TestPOJOs.POJOWithNullables;
import org.apache.beam.sdk.schemas.utils.TestPOJOs.PrimitiveArrayPOJO;
import org.apache.beam.sdk.schemas.utils.TestPOJOs.PrimitiveMapPOJO;
import org.apache.beam.sdk.schemas.utils.TestPOJOs.SimplePOJO;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.joda.time.DateTime;
import org.joda.time.Instant;
import org.junit.Test;

/** Tests for the {@link POJOUtils} class. */
@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
})
public class POJOUtilsTest {
  static final DateTime DATE = DateTime.parse("1979-03-14");
  static final Instant INSTANT = DateTime.parse("1979-03-15").toInstant();
  static final byte[] BYTE_ARRAY = "byteArray".getBytes(StandardCharsets.UTF_8);
  static final ByteBuffer BYTE_BUFFER =
      ByteBuffer.wrap("byteBuffer".getBytes(StandardCharsets.UTF_8));

  @Test
  public void testNullables() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            new TypeDescriptor<POJOWithNullables>() {}, JavaFieldTypeSupplier.INSTANCE);
    assertTrue(schema.getField("str").getType().getNullable());
    assertFalse(schema.getField("anInt").getType().getNullable());
  }

  @Test
  public void testSimplePOJO() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            new TypeDescriptor<SimplePOJO>() {}, JavaFieldTypeSupplier.INSTANCE);
    assertEquals(SIMPLE_POJO_SCHEMA, schema);
  }

  @Test
  public void testJavaTimePOJO() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            new TypeDescriptor<JavaTimePOJO>() {}, JavaFieldTypeSupplier.INSTANCE);
    assertEquals(JAVA_TIME_POJO_SCHEMA, schema);
  }

  /**
   * Regression test for #37524: Joda {@link Instant} must continue to map to {@link
   * FieldType#DATETIME}, not the new {@code java.time.Instant} logical type. This guards the branch
   * ordering in {@code StaticSchemaInference.fieldFromType}.
   */
  @Test
  public void testJodaInstantStillInfersAsDatetime() {
    FieldType jodaInferred =
        StaticSchemaInference.fieldFromType(
            TypeDescriptor.of(Instant.class), JavaFieldTypeSupplier.INSTANCE);
    assertEquals(FieldType.DATETIME, jodaInferred);

    FieldType javaTimeInferred =
        StaticSchemaInference.fieldFromType(
            TypeDescriptor.of(java.time.Instant.class), JavaFieldTypeSupplier.INSTANCE);
    assertEquals(TypeName.LOGICAL_TYPE, javaTimeInferred.getTypeName());
    assertEquals(NanosInstant.IDENTIFIER, javaTimeInferred.getLogicalType().getIdentifier());
  }

  @Test
  public void testNestedPOJO() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            new TypeDescriptor<NestedPOJO>() {}, JavaFieldTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(NESTED_POJO_SCHEMA, schema);
  }

  @Test
  public void testNestedPOJOWithSimplePOJO() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            new TypeDescriptor<TestPOJOs.NestedPOJOWithSimplePOJO>() {},
            JavaFieldTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(NESTED_POJO_WITH_SIMPLE_POJO_SCHEMA, schema);
  }

  @Test
  public void testPrimitiveArray() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            new TypeDescriptor<PrimitiveArrayPOJO>() {}, JavaFieldTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(PRIMITIVE_ARRAY_POJO_SCHEMA, schema);
  }

  @Test
  public void testNestedArray() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            new TypeDescriptor<NestedArrayPOJO>() {}, JavaFieldTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(NESTED_ARRAY_POJO_SCHEMA, schema);
  }

  @Test
  public void testNestedCollection() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            new TypeDescriptor<NestedCollectionPOJO>() {}, JavaFieldTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(NESTED_COLLECTION_POJO_SCHEMA, schema);
  }

  @Test
  public void testPrimitiveMap() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            new TypeDescriptor<PrimitiveMapPOJO>() {}, JavaFieldTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(PRIMITIVE_MAP_POJO_SCHEMA, schema);
  }

  @Test
  public void testNestedMap() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            new TypeDescriptor<NestedMapPOJO>() {}, JavaFieldTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(NESTED_MAP_POJO_SCHEMA, schema);
  }

  @Test
  public void testGeneratedSimpleGetters() {
    SimplePOJO simplePojo =
        new SimplePOJO(
            "field1",
            (byte) 41,
            (short) 42,
            43,
            44L,
            true,
            DATE,
            INSTANT,
            BYTE_ARRAY,
            BYTE_BUFFER,
            new BigDecimal(42),
            new StringBuilder("stringBuilder"));

    List<FieldValueGetter<SimplePOJO, Object>> getters =
        POJOUtils.getGetters(
            new TypeDescriptor<SimplePOJO>() {},
            SIMPLE_POJO_SCHEMA,
            JavaFieldTypeSupplier.INSTANCE,
            new DefaultTypeConversionsFactory());
    assertEquals(12, getters.size());
    assertEquals("str", getters.get(0).name());
    assertEquals("field1", getters.get(0).get(simplePojo));
    assertEquals((byte) 41, getters.get(1).get(simplePojo));
    assertEquals((short) 42, getters.get(2).get(simplePojo));
    assertEquals((int) 43, getters.get(3).get(simplePojo));
    assertEquals((long) 44, getters.get(4).get(simplePojo));
    assertTrue((Boolean) getters.get(5).get(simplePojo));
    assertEquals(DATE.toInstant(), getters.get(6).get(simplePojo));
    assertEquals(INSTANT, getters.get(7).get(simplePojo));
    assertArrayEquals("Unexpected bytes", BYTE_ARRAY, (byte[]) getters.get(8).get(simplePojo));
    assertArrayEquals(
        "Unexpected bytes", BYTE_BUFFER.array(), (byte[]) getters.get(9).get(simplePojo));
    assertEquals(new BigDecimal(42), getters.get(10).get(simplePojo));
    assertEquals("stringBuilder", getters.get(11).get(simplePojo));
  }

  @Test
  public void testGeneratedSimpleBoxedGetters() {
    POJOWithBoxedFields pojo = new POJOWithBoxedFields((byte) 41, (short) 42, 43, 44L, true);

    List<FieldValueGetter<@NonNull POJOWithBoxedFields, Object>> getters =
        POJOUtils.getGetters(
            new TypeDescriptor<POJOWithBoxedFields>() {},
            POJO_WITH_BOXED_FIELDS_SCHEMA,
            JavaFieldTypeSupplier.INSTANCE,
            new DefaultTypeConversionsFactory());
    assertEquals((byte) 41, getters.get(0).get(pojo));
    assertEquals((short) 42, getters.get(1).get(pojo));
    assertEquals((int) 43, getters.get(2).get(pojo));
    assertEquals((long) 44, getters.get(3).get(pojo));
    assertTrue((Boolean) getters.get(4).get(pojo));
  }

  private static class CustomTypeConversionsFactory extends DefaultTypeConversionsFactory {}

  private static Class<?> defineWidePojoClass(
      String simpleName, int fieldCount, boolean withDefaultCtor) throws Exception {
    DynamicType.Builder<Object> builder =
        new ByteBuddy()
            .subclass(Object.class)
            .name(POJOUtilsTest.class.getPackage().getName() + "." + simpleName)
            .modifiers(Modifier.PUBLIC);
    if (!withDefaultCtor) {
      builder =
          new ByteBuddy()
              .subclass(
                  Object.class,
                  net.bytebuddy.dynamic.scaffold.subclass.ConstructorStrategy.Default
                      .NO_CONSTRUCTORS)
              .name(POJOUtilsTest.class.getPackage().getName() + "." + simpleName)
              .modifiers(Modifier.PUBLIC)
              .defineConstructor(Modifier.PUBLIC)
              .withParameters(int.class)
              .intercept(MethodCall.invoke(Object.class.getDeclaredConstructor()));
    }
    for (int i = 0; i < fieldCount; i++) {
      Class<?> fieldClass =
          (i % 3 == 0) ? int.class : ((i % 3 == 1) ? String.class : LocalDate.class);
      builder = builder.defineField("f" + i, fieldClass, Modifier.PUBLIC);
    }
    return builder
        .make()
        .load(POJOUtilsTest.class.getClassLoader(), getClassLoadingStrategy(POJOUtilsTest.class))
        .getLoaded();
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testChunkedWidePojoSetFieldCreator() throws Exception {
    final int fieldCount = 135; // > 128 triggers 3 chunks (64 + 64 + 7)
    Class<?> wideClass = defineWidePojoClass("GeneratedWidePojo135", fieldCount, true);
    TypeDescriptor<Object> td = TypeDescriptor.of((Class<Object>) wideClass);
    Schema schema = POJOUtils.schemaFromPojoClass(td, JavaFieldTypeSupplier.INSTANCE);
    assertEquals(fieldCount, schema.getFieldCount());

    SchemaUserTypeCreator creator =
        POJOUtils.getSetFieldCreator(
            td, schema, JavaFieldTypeSupplier.INSTANCE, DefaultTypeConversionsFactory.INSTANCE);
    Object[] params = new Object[fieldCount];
    for (int i = 0; i < fieldCount; i++) {
      int idx = Integer.parseInt(schema.getField(i).getName().substring(1));
      if (idx % 3 == 0) {
        params[i] = idx;
      } else if (idx % 3 == 1) {
        params[i] = "val-" + idx;
      } else {
        params[i] = LocalDate.ofEpochDay(idx);
      }
    }
    Object instance = creator.create(params);
    for (int i = 0; i < fieldCount; i++) {
      String name = schema.getField(i).getName();
      assertEquals(params[i], wideClass.getField(name).get(instance));
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testChunkedWidePojoMissingNoArgConstructorFailsAtGeneration() throws Exception {
    final int fieldCount = 130;
    Class<?> wideClass = defineWidePojoClass("GeneratedWidePojoNoCtor130", fieldCount, false);
    TypeDescriptor<Object> td = TypeDescriptor.of((Class<Object>) wideClass);
    Schema schema = POJOUtils.schemaFromPojoClass(td, JavaFieldTypeSupplier.INSTANCE);

    assertThrows(
        RuntimeException.class,
        () ->
            POJOUtils.getSetFieldCreator(
                td,
                schema,
                JavaFieldTypeSupplier.INSTANCE,
                DefaultTypeConversionsFactory.INSTANCE));
  }

  public static class LogicalFieldsPojo {
    public LocalDate date;
    public LocalTime time;
    public LocalDateTime dateTime;
    public java.time.Instant instant;
    public UUID uuid;
  }

  @Test
  public void testDirectLogicalTypeGetterOnPojo() {
    Schema schema =
        POJOUtils.schemaFromPojoClass(
            TypeDescriptor.of(LogicalFieldsPojo.class), JavaFieldTypeSupplier.INSTANCE);
    LogicalFieldsPojo pojo = new LogicalFieldsPojo();
    pojo.date = LocalDate.of(2026, 5, 10);
    pojo.time = LocalTime.of(12, 34, 56);
    pojo.dateTime = LocalDateTime.of(2026, 5, 10, 12, 34, 56);
    pojo.instant = java.time.Instant.ofEpochSecond(1_700_000_000L, 123_456_789);
    pojo.uuid = UUID.randomUUID();

    List<FieldValueGetter<LogicalFieldsPojo, Object>> getters =
        POJOUtils.getGetters(
            TypeDescriptor.of(LogicalFieldsPojo.class),
            schema,
            JavaFieldTypeSupplier.INSTANCE,
            DefaultTypeConversionsFactory.INSTANCE);
    for (FieldValueGetter<LogicalFieldsPojo, Object> getter : getters) {
      assertTrue(getter.name(), getter instanceof DirectLogicalTypeGetter);
      Object raw = getter.getRaw(pojo);
      switch (getter.name()) {
        case "date":
          assertEquals(pojo.date, raw);
          break;
        case "time":
          assertEquals(pojo.time, raw);
          break;
        case "dateTime":
          assertEquals(pojo.dateTime, raw);
          break;
        case "instant":
          assertEquals(pojo.instant, raw);
          break;
        case "uuid":
          assertEquals(pojo.uuid, raw);
          break;
        default:
          throw new AssertionError("Unexpected field: " + getter.name());
      }
    }

    LogicalFieldsPojo empty = new LogicalFieldsPojo();
    assertNull(getters.get(0).getRaw(empty));

    FieldValueGetter<LogicalFieldsPojo, Object> customGetter =
        POJOUtils.createGetter(
            JavaFieldTypeSupplier.INSTANCE
                .get(TypeDescriptor.of(LogicalFieldsPojo.class), schema)
                .get(0),
            new CustomTypeConversionsFactory());
    assertFalse(customGetter instanceof DirectLogicalTypeGetter);
  }

  @Test
  @SuppressWarnings({"unchecked", "JdkObsolete"})
  public void testChunkedWidePojoWithSetAndHashMapFields() throws Exception {
    // >128 fields triggers SetFieldChunkInstruction; include Set/HashSet/HashMap/TreeMap/LinkedList
    // to verify chunked bytecode passes JVM verification and narrows container types cleanly.
    DynamicType.Builder<Object> builder =
        new ByteBuddy()
            .subclass(Object.class)
            .name(POJOUtilsTest.class.getPackage().getName() + ".GeneratedWideContainerPojo135")
            .modifiers(Modifier.PUBLIC);
    for (int i = 0; i < 130; i++) {
      builder = builder.defineField("f" + i, int.class, Modifier.PUBLIC);
    }
    builder =
        builder
            .defineField(
                "fSet",
                TypeDescription.Generic.Builder.parameterizedType(Set.class, String.class).build(),
                Modifier.PUBLIC)
            .defineField(
                "fHashSet",
                TypeDescription.Generic.Builder.parameterizedType(HashSet.class, String.class)
                    .build(),
                Modifier.PUBLIC)
            .defineField(
                "fHashMap",
                TypeDescription.Generic.Builder.parameterizedType(
                        HashMap.class, String.class, Integer.class)
                    .build(),
                Modifier.PUBLIC)
            .defineField(
                "fTreeMap",
                TypeDescription.Generic.Builder.parameterizedType(
                        TreeMap.class, String.class, Integer.class)
                    .build(),
                Modifier.PUBLIC)
            .defineField(
                "fLinkedList",
                TypeDescription.Generic.Builder.parameterizedType(LinkedList.class, String.class)
                    .build(),
                Modifier.PUBLIC);
    Class<?> wideClass =
        builder
            .make()
            .load(
                POJOUtilsTest.class.getClassLoader(), getClassLoadingStrategy(POJOUtilsTest.class))
            .getLoaded();

    TypeDescriptor<Object> td = TypeDescriptor.of((Class<Object>) wideClass);
    Schema schema = POJOUtils.schemaFromPojoClass(td, JavaFieldTypeSupplier.INSTANCE);
    assertEquals(135, schema.getFieldCount());

    SchemaUserTypeCreator creator =
        POJOUtils.getSetFieldCreator(
            td, schema, JavaFieldTypeSupplier.INSTANCE, DefaultTypeConversionsFactory.INSTANCE);

    List<String> listInput = Arrays.asList("x", "y");
    Object[] params = new Object[schema.getFieldCount()];
    for (int i = 0; i < schema.getFieldCount(); i++) {
      String name = schema.getField(i).getName();
      switch (name) {
        case "fSet":
        case "fHashSet":
        case "fLinkedList":
          params[i] = listInput;
          break;
        case "fHashMap":
        case "fTreeMap":
          params[i] = Collections.singletonMap("k", 9);
          break;
        default:
          params[i] = Integer.parseInt(name.substring(1));
          break;
      }
    }
    Object instance = creator.create(params);
    assertEquals(new HashSet<>(listInput), wideClass.getField("fSet").get(instance));
    assertEquals(new HashSet<>(listInput), wideClass.getField("fHashSet").get(instance));
    assertEquals(new LinkedList<>(listInput), wideClass.getField("fLinkedList").get(instance));
    assertEquals(
        new HashMap<>(Collections.singletonMap("k", 9)),
        wideClass.getField("fHashMap").get(instance));
    assertEquals(
        new TreeMap<>(Collections.singletonMap("k", 9)),
        wideClass.getField("fTreeMap").get(instance));
  }
}
