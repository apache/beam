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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.security.InvalidParameterException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.beam.sdk.schemas.FieldValueGetter;
import org.apache.beam.sdk.schemas.JavaFieldSchema.JavaFieldTypeSupplier;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.SchemaUserTypeCreator;
import org.apache.beam.sdk.schemas.annotations.SchemaCreate;
import org.apache.beam.sdk.schemas.logicaltypes.Date;
import org.apache.beam.sdk.schemas.logicaltypes.DateTime;
import org.apache.beam.sdk.schemas.logicaltypes.MicrosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.Time;
import org.apache.beam.sdk.schemas.logicaltypes.UuidLogicalType;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.DefaultTypeConversionsFactory;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.TransformingMap;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.SerializableFunctions;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.joda.time.Instant;
import org.joda.time.ReadableInstant;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link ByteBuddyUtils}, {@link ConvertHelpers}, and {@link ReflectUtils}. */
@RunWith(JUnit4.class)
public class ByteBuddyUtilsTest {

  public enum Color {
    RED,
    GREEN,
    BLUE
  }

  private static class CustomTypeConversionsFactory extends DefaultTypeConversionsFactory {}

  @Test
  public void testInferredAndMatchesLogicalType() {
    assertSame(SqlTypes.DATE, ByteBuddyUtils.inferredLogicalTypeFor(LocalDate.class));
    assertSame(SqlTypes.TIME, ByteBuddyUtils.inferredLogicalTypeFor(LocalTime.class));
    assertSame(SqlTypes.DATETIME, ByteBuddyUtils.inferredLogicalTypeFor(LocalDateTime.class));
    assertNotNull(ByteBuddyUtils.inferredLogicalTypeFor(java.time.Instant.class));
    assertSame(SqlTypes.UUID, ByteBuddyUtils.inferredLogicalTypeFor(UUID.class));
    assertNull(ByteBuddyUtils.inferredLogicalTypeFor(String.class));

    assertTrue(ByteBuddyUtils.matchesInferredLogicalType(new Date(), LocalDate.class));
    assertFalse(ByteBuddyUtils.matchesInferredLogicalType(new Time(), LocalDate.class));
    assertTrue(ByteBuddyUtils.matchesInferredLogicalType(new Time(), LocalTime.class));
    assertTrue(ByteBuddyUtils.matchesInferredLogicalType(new DateTime(), LocalDateTime.class));
    assertTrue(ByteBuddyUtils.matchesInferredLogicalType(DateTime.of(9), LocalDateTime.class));
    assertFalse(ByteBuddyUtils.matchesInferredLogicalType(DateTime.of(3), LocalDateTime.class));
    assertFalse(ByteBuddyUtils.matchesInferredLogicalType(new Time(), LocalDateTime.class));
    assertTrue(
        ByteBuddyUtils.matchesInferredLogicalType(new NanosInstant(), java.time.Instant.class));
    assertFalse(
        ByteBuddyUtils.matchesInferredLogicalType(new MicrosInstant(), java.time.Instant.class));
    assertTrue(ByteBuddyUtils.matchesInferredLogicalType(new UuidLogicalType(), UUID.class));
    assertFalse(ByteBuddyUtils.matchesInferredLogicalType(null, LocalDate.class));
    assertFalse(ByteBuddyUtils.matchesInferredLogicalType(new Date(), String.class));
  }

  @Test
  public void testConvertLogicalTypeForSetter() {
    LocalDate date = LocalDate.of(2026, 8, 1);
    Date dateLogicalType = new Date();
    assertSame(
        date, ByteBuddyUtils.convertLogicalTypeForSetter(dateLogicalType, LocalDate.class, date));
    assertEquals(
        date,
        ByteBuddyUtils.convertLogicalTypeForSetter(
            dateLogicalType, LocalDate.class, dateLogicalType.toBaseType(date)));
  }

  @Test
  public void testIdentityProbeAndFunction() {
    assertTrue(ByteBuddyUtils.IDENTITY_PROBE.isValid());
    assertThrows(
        UnsupportedOperationException.class, () -> ByteBuddyUtils.IDENTITY_PROBE.apply(null, null));
    Object obj = new Object();
    assertSame(obj, ByteBuddyUtils.IDENTITY_FUNCTION.apply(obj));
  }

  @Test
  public void testEnumConstantForOrdinal() {
    assertSame(Color.RED, ByteBuddyUtils.enumConstantForOrdinal(Color.class, 0));
    assertSame(Color.BLUE, ByteBuddyUtils.enumConstantForOrdinal(Color.class, 2));
    assertThrows(
        IllegalArgumentException.class,
        () -> ByteBuddyUtils.enumConstantForOrdinal(Color.class, -1));
    assertThrows(
        IllegalArgumentException.class,
        () -> ByteBuddyUtils.enumConstantForOrdinal(Color.class, 3));
  }

  @Test
  public void testContainerHelpers() {
    List<String> existingList = Arrays.asList("a", "bb");
    assertSame(existingList, ByteBuddyUtils.ensureList(existingList));
    LinkedHashSet<String> set = new LinkedHashSet<>(existingList);
    List<String> copiedList = ByteBuddyUtils.ensureList(set);
    assertNotSame(set, copiedList);
    assertEquals(existingList, copiedList);

    ArrayList<String> existingArrayList = new ArrayList<>(existingList);
    assertSame(existingArrayList, ByteBuddyUtils.ensureArrayList(existingArrayList));
    ArrayList<String> copiedArrayList = ByteBuddyUtils.ensureArrayList(existingList);
    assertNotSame(existingList, copiedArrayList);
    assertEquals(existingList, copiedArrayList);

    // RandomAccess list, non-RandomAccess collection, and plain Iterable.
    assertEquals(
        Arrays.asList(1, 2),
        ByteBuddyUtils.transformToArrayList(existingArrayList, String::length));
    assertEquals(Arrays.asList(1, 2), ByteBuddyUtils.transformToArrayList(set, String::length));
    Iterable<String> plainIterable =
        new Iterable<String>() {
          @Override
          public java.util.Iterator<String> iterator() {
            return existingList.iterator();
          }
        };
    assertEquals(
        Arrays.asList(1, 2), ByteBuddyUtils.transformToArrayList(plainIterable, String::length));
  }

  @Test
  public void testTransformingMapEqualsHashCodeAndTreeMap() {
    Map<String, Integer> source = new HashMap<>();
    source.put("a", 1);
    source.put("bb", 2);
    TransformingMap<String, Integer, String, String> tm1 =
        ByteBuddyUtils.getTransformingMap(source, k -> k, Object::toString);
    TransformingMap<String, Integer, String, String> tm2 =
        ByteBuddyUtils.getTransformingMap(source, k -> k, Object::toString);

    Map<String, String> plain = new HashMap<>();
    plain.put("a", "1");
    plain.put("bb", "2");

    assertEquals(tm1, tm1);
    assertEquals(tm1, tm2);
    assertEquals(tm1, plain);
    Object notAMap = "not-a-map";
    assertNotEquals(tm1, notAMap);
    assertEquals(plain.hashCode(), tm1.hashCode());

    TreeMap<String, Integer> sortedSource = new TreeMap<>(source);
    TransformingMap<String, Integer, String, String> sortedTm =
        ByteBuddyUtils.getTransformingMap(sortedSource, k -> k, Object::toString);
    assertEquals(plain, sortedTm);
  }

  @Test
  public void testIsIdentityConversionAcrossContainers() {
    DefaultTypeConversionsFactory factory = DefaultTypeConversionsFactory.INSTANCE;
    // Getter conversions.
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s -> factory.createGetterConversions(s).convert(TypeDescriptor.of(String.class))));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s -> factory.createGetterConversions(s).convert(TypeDescriptor.of(int[].class))));
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createGetterConversions(s)
                    .convert(new TypeDescriptor<Iterable<String>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createGetterConversions(s)
                    .convert(new TypeDescriptor<Iterable<StringBuilder>>() {})));
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createGetterConversions(s)
                    .convert(new TypeDescriptor<Collection<String>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createGetterConversions(s)
                    .convert(new TypeDescriptor<Collection<StringBuilder>>() {})));
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory.createGetterConversions(s).convert(new TypeDescriptor<List<String>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createGetterConversions(s)
                    .convert(new TypeDescriptor<List<StringBuilder>>() {})));
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createGetterConversions(s)
                    .convert(new TypeDescriptor<Map<String, Integer>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createGetterConversions(s)
                    .convert(new TypeDescriptor<Map<String, StringBuilder>>() {})));

    // Setter conversions.
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s -> factory.createSetterConversions(s).convert(TypeDescriptor.of(String[].class))));
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<Iterable<String>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<Iterable<StringBuilder>>() {})));
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<Collection<String>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<Collection<StringBuilder>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory.createSetterConversions(s).convert(new TypeDescriptor<List<String>>() {})));
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<Map<String, Integer>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<Map<StringBuilder, String>>() {})));
  }

  public static class MixedContainerAndInstantPojo {
    public Map<String, Integer> idMap;
    public Map<String, StringBuilder> valConvMap;
    public Map<StringBuilder, String> keyConvMap;
    public Map<StringBuilder, StringBuilder> bothConvMap;
    public List<String> idList;
    public ArrayList<String> idArrayList;
    public List<StringBuilder> convList;
    public Collection<StringBuilder> convCol;
    public Iterable<StringBuilder> convIter;
    public StringBuilder[] convArray;
    public Instant instant;
    public ReadableInstant readableInstant;
    public Color color;
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testGeneratedContainerMapInstantAndEnumConversions() {
    TypeDescriptor<MixedContainerAndInstantPojo> td =
        TypeDescriptor.of(MixedContainerAndInstantPojo.class);
    Schema schema = POJOUtils.schemaFromPojoClass(td, JavaFieldTypeSupplier.INSTANCE);
    List<FieldValueGetter<MixedContainerAndInstantPojo, Object>> getters =
        POJOUtils.getGetters(
            td, schema, JavaFieldTypeSupplier.INSTANCE, DefaultTypeConversionsFactory.INSTANCE);
    SchemaUserTypeCreator creator =
        POJOUtils.getSetFieldCreator(
            td, schema, JavaFieldTypeSupplier.INSTANCE, DefaultTypeConversionsFactory.INSTANCE);

    MixedContainerAndInstantPojo pojo = new MixedContainerAndInstantPojo();
    pojo.idMap = Collections.singletonMap("k", 1);
    pojo.valConvMap = Collections.singletonMap("k", new StringBuilder("v"));
    pojo.keyConvMap = Collections.singletonMap(new StringBuilder("k"), "v");
    pojo.bothConvMap = Collections.singletonMap(new StringBuilder("k"), new StringBuilder("v"));
    pojo.idList = Arrays.asList("x", "y");
    pojo.idArrayList = new ArrayList<>(Arrays.asList("p", "q"));
    pojo.convList = Collections.singletonList(new StringBuilder("cl"));
    pojo.convCol = Collections.singletonList(new StringBuilder("cc"));
    pojo.convIter = Collections.singletonList(new StringBuilder("ci"));
    pojo.convArray = new StringBuilder[] {new StringBuilder("ca")};
    pojo.instant = Instant.ofEpochMilli(123456L);
    pojo.readableInstant = new org.joda.time.DateTime(789012L);
    pojo.color = Color.GREEN;

    Object[] extracted = new Object[schema.getFieldCount()];
    for (int i = 0; i < getters.size(); i++) {
      extracted[i] = getters.get(i).get(pojo);
      if ("idMap".equals(getters.get(i).name())) {
        assertSame(pojo.idMap, extracted[i]);
      }
    }

    MixedContainerAndInstantPojo roundTripped =
        (MixedContainerAndInstantPojo) creator.create(extracted);
    assertSame(pojo.idMap, roundTripped.idMap);
    assertEquals("v", roundTripped.valConvMap.get("k").toString());
    assertEquals("v", roundTripped.keyConvMap.values().iterator().next());
    assertEquals("v", roundTripped.bothConvMap.values().iterator().next().toString());
    assertSame(pojo.idList, roundTripped.idList);
    assertSame(pojo.idArrayList, roundTripped.idArrayList);
    assertEquals("cl", roundTripped.convList.get(0).toString());
    assertEquals("cc", roundTripped.convCol.iterator().next().toString());
    assertEquals("ci", roundTripped.convIter.iterator().next().toString());
    assertEquals("ca", roundTripped.convArray[0].toString());
    assertEquals(pojo.instant, roundTripped.instant);
    assertEquals(pojo.readableInstant.toInstant(), roundTripped.readableInstant);
    assertSame(Color.GREEN, roundTripped.color);
  }

  @Test
  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testConvertHelpersGetConvertPrimitive() {
    DefaultTypeConversionsFactory defaultFactory = DefaultTypeConversionsFactory.INSTANCE;

    // Identity conversion returns SerializableFunctions.identity() and is cached.
    SerializableFunction<String, String> strFn1 =
        (SerializableFunction)
            ConvertHelpers.getConvertPrimitive(
                FieldType.STRING, TypeDescriptor.of(String.class), defaultFactory);
    SerializableFunction<String, String> strFn2 =
        (SerializableFunction)
            ConvertHelpers.getConvertPrimitive(
                FieldType.STRING, TypeDescriptor.of(String.class), defaultFactory);
    assertEquals(SerializableFunctions.identity().getClass(), strFn1.getClass());
    assertSame("hello", strFn1.apply("hello"));
    assertSame(strFn1, strFn2);

    // Primitive type boxes to wrapper.
    SerializableFunction<Integer, Integer> intFn =
        (SerializableFunction)
            ConvertHelpers.getConvertPrimitive(
                FieldType.INT32, TypeDescriptor.of(int.class), defaultFactory);
    assertEquals(Integer.valueOf(42), intFn.apply(42));

    // Non-identity conversion (String -> StringBuilder) is cached for default factory.
    SerializableFunction<String, StringBuilder> sbFn1 =
        (SerializableFunction)
            ConvertHelpers.getConvertPrimitive(
                FieldType.STRING, TypeDescriptor.of(StringBuilder.class), defaultFactory);
    SerializableFunction<String, StringBuilder> sbFn2 =
        (SerializableFunction)
            ConvertHelpers.getConvertPrimitive(
                FieldType.STRING, TypeDescriptor.of(StringBuilder.class), defaultFactory);
    assertSame(sbFn1, sbFn2);
    assertEquals("hello", sbFn1.apply("hello").toString());

    // Custom TypeConversionsFactory bypasses shared cache.
    SerializableFunction<String, StringBuilder> customFn1 =
        (SerializableFunction)
            ConvertHelpers.getConvertPrimitive(
                FieldType.STRING,
                TypeDescriptor.of(StringBuilder.class),
                new CustomTypeConversionsFactory());
    SerializableFunction<String, StringBuilder> customFn2 =
        (SerializableFunction)
            ConvertHelpers.getConvertPrimitive(
                FieldType.STRING,
                TypeDescriptor.of(StringBuilder.class),
                new CustomTypeConversionsFactory());
    assertNotSame(customFn1, customFn2);
    assertEquals("world", customFn1.apply("world").toString());

    // Mismatched field type throws IllegalArgumentException.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ConvertHelpers.getConvertPrimitive(
                FieldType.INT64, TypeDescriptor.of(String.class), defaultFactory));
  }

  public static class AnnotatedFactoryClass {
    @SchemaCreate
    public AnnotatedFactoryClass() {}

    @SchemaCreate
    public static AnnotatedFactoryClass create() {
      return new AnnotatedFactoryClass();
    }
  }

  public static class HiddenAnnotationsClass {
    @SchemaCreate
    private HiddenAnnotationsClass() {}

    @SchemaCreate
    protected HiddenAnnotationsClass(int x) {}

    @SchemaCreate
    private static HiddenAnnotationsClass privateCreate() {
      return new HiddenAnnotationsClass();
    }

    @SchemaCreate
    protected static HiddenAnnotationsClass protectedCreate() {
      return new HiddenAnnotationsClass();
    }

    @SchemaCreate
    public HiddenAnnotationsClass nonStaticCreate() {
      return this;
    }
  }

  public static class InvalidCreateReturnClass {
    @SchemaCreate
    public static String badCreate() {
      return "wrong";
    }
  }

  @Test
  public void testReflectUtilsAnnotatedCachingAndValidation() {
    Constructor<?> ctor1 = ReflectUtils.getAnnotatedConstructor(AnnotatedFactoryClass.class);
    Constructor<?> ctor2 = ReflectUtils.getAnnotatedConstructor(AnnotatedFactoryClass.class);
    assertNotNull(ctor1);
    assertEquals(ctor1, ctor2);

    Method m1 = ReflectUtils.getAnnotatedCreateMethod(AnnotatedFactoryClass.class);
    Method m2 = ReflectUtils.getAnnotatedCreateMethod(AnnotatedFactoryClass.class);
    assertNotNull(m1);
    assertEquals(m1, m2);

    // Negative caching and private/protected/non-static filtering.
    assertNull(ReflectUtils.getAnnotatedConstructor(HiddenAnnotationsClass.class));
    assertNull(ReflectUtils.getAnnotatedConstructor(HiddenAnnotationsClass.class));
    assertNull(ReflectUtils.getAnnotatedCreateMethod(HiddenAnnotationsClass.class));
    assertNull(ReflectUtils.getAnnotatedCreateMethod(HiddenAnnotationsClass.class));

    assertThrows(
        InvalidParameterException.class,
        () -> ReflectUtils.getAnnotatedCreateMethod(InvalidCreateReturnClass.class));
  }
}
