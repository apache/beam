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

import com.google.common.collect.Lists;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.security.InvalidParameterException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.Vector;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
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
    assertSame(date, ByteBuddyUtils.toLocalDate(date));
    assertEquals(date, ByteBuddyUtils.toLocalDate(new Date().toBaseType(date)));
    assertNull(ByteBuddyUtils.toLocalDate(null));

    LocalTime time = LocalTime.of(9, 15, 30);
    assertSame(time, ByteBuddyUtils.toLocalTime(time));
    assertEquals(time, ByteBuddyUtils.toLocalTime(new Time().toBaseType(time)));
    assertNull(ByteBuddyUtils.toLocalTime(null));

    LocalDateTime dt = LocalDateTime.of(2026, 8, 1, 9, 15, 30, 123);
    assertSame(dt, ByteBuddyUtils.toLocalDateTime(dt));
    assertEquals(dt, ByteBuddyUtils.toLocalDateTime(new DateTime().toBaseType(dt)));
    assertNull(ByteBuddyUtils.toLocalDateTime(null));

    java.time.Instant inst = java.time.Instant.ofEpochSecond(1_700_000_000L, 42);
    assertSame(inst, ByteBuddyUtils.toJavaInstant(inst));
    assertEquals(inst, ByteBuddyUtils.toJavaInstant(new NanosInstant().toBaseType(inst)));
    assertNull(ByteBuddyUtils.toJavaInstant(null));

    UUID uuid = UUID.randomUUID();
    assertSame(uuid, ByteBuddyUtils.toUuid(uuid));
    assertEquals(uuid, ByteBuddyUtils.toUuid(new UuidLogicalType().toBaseType(uuid)));
    assertNull(ByteBuddyUtils.toUuid(null));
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
    List<String> fixedList = Arrays.asList("a", "bb");
    ArrayList<String> existingArrayList = new ArrayList<>(fixedList);
    assertSame(existingArrayList, ByteBuddyUtils.ensureArrayList(existingArrayList));
    ArrayList<String> copiedFromFixed = ByteBuddyUtils.ensureArrayList(fixedList);
    assertNotSame(fixedList, copiedFromFixed);
    assertEquals(fixedList, copiedFromFixed);
    copiedFromFixed.add("c");
    assertEquals(3, copiedFromFixed.size());

    // Lazy Lists.transform view must be materialized into an ArrayList.
    List<String> lazyView = Lists.transform(existingArrayList, s -> s + "!");
    ArrayList<String> materialized = ByteBuddyUtils.ensureArrayList(lazyView);
    assertNotSame(lazyView, materialized);
    assertEquals(Arrays.asList("a!", "bb!"), materialized);

    LinkedHashSet<String> set = new LinkedHashSet<>(fixedList);
    ArrayList<String> copiedFromSet = ByteBuddyUtils.ensureArrayList(set);
    assertNotSame(set, copiedFromSet);
    assertEquals(fixedList, copiedFromSet);
    assertNull(ByteBuddyUtils.ensureArrayList(null));

    // RandomAccess list, non-RandomAccess collection, plain Iterable, and null.
    assertEquals(
        Arrays.asList(1, 2),
        ByteBuddyUtils.transformToArrayList(existingArrayList, String::length));
    assertEquals(Arrays.asList(1, 2), ByteBuddyUtils.transformToArrayList(set, String::length));
    Iterable<String> plainIterable =
        new Iterable<String>() {
          @Override
          public java.util.Iterator<String> iterator() {
            return fixedList.iterator();
          }
        };
    assertEquals(
        Arrays.asList(1, 2), ByteBuddyUtils.transformToArrayList(plainIterable, String::length));
    assertNull(ByteBuddyUtils.transformToArrayList(null, String::length));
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
    // Narrowing container subtypes must NOT be treated as identity conversions.
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s -> factory.createSetterConversions(s).convert(new TypeDescriptor<Set<String>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<HashSet<String>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<LinkedList<String>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<HashMap<String, Integer>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<TreeMap<String, Integer>>() {})));
    assertFalse(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<CustomStringIterable>() {})));
    // Joda Instant and ReadableInstant are exact setter identities (Row normalizes to Instant).
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s -> factory.createSetterConversions(s).convert(TypeDescriptor.of(Instant.class))));
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(TypeDescriptor.of(ReadableInstant.class))));
    assertTrue(
        ByteBuddyUtils.isIdentityConversion(
            s ->
                factory
                    .createSetterConversions(s)
                    .convert(new TypeDescriptor<Map<String, Instant>>() {})));
  }

  public static class CustomStringIterable implements Iterable<String> {
    private final List<String> delegate;

    public CustomStringIterable(List<String> delegate) {
      this.delegate = delegate;
    }

    @Override
    public Iterator<String> iterator() {
      return delegate.iterator();
    }
  }

  public static class ContainerSubtypesPojo {
    public Set<String> fSet;
    public HashSet<String> fHashSet;
    public LinkedHashSet<String> fLinkedHashSet;
    public SortedSet<String> fSortedSet;
    public NavigableSet<String> fNavigableSet;
    public TreeSet<String> fTreeSet;
    public Set<StringBuilder> fConvSet;
    public LinkedList<String> fLinkedList;
    public LinkedList<StringBuilder> fConvLinkedList;
    public HashMap<String, Integer> fHashMap;
    public LinkedHashMap<String, Integer> fLinkedHashMap;
    public SortedMap<String, Integer> fSortedMap;
    public NavigableMap<String, Integer> fNavigableMap;
    public TreeMap<String, Integer> fTreeMap;
    public ConcurrentMap<String, Integer> fConcurrentMap;
    public ConcurrentHashMap<String, Integer> fConcurrentHashMap;
    public HashMap<String, StringBuilder> fConvHashMap;
    public TreeMap<String, StringBuilder> fConvTreeMap;
    public ArrayDeque<String> fQueue;
    public Vector<String> fVector;
    public Hashtable<String, Integer> fHashtable;
    public CustomStringIterable fCustomIter;
  }

  @Test
  @SuppressWarnings({"unchecked", "JdkObsolete"})
  public void testContainerSubtypeEnsureHelpersAndPojoCreator() {
    // Direct helper tests covering both zero-copy pass-through and conversion branches.
    List<String> list = Arrays.asList("b", "a");
    LinkedList<String> ll = new LinkedList<>(list);
    assertSame(ll, ByteBuddyUtils.ensureLinkedList(ll));
    assertEquals(ll, ByteBuddyUtils.ensureLinkedList(list));

    Set<String> hs = new HashSet<>(list);
    assertSame(hs, ByteBuddyUtils.ensureSet(hs));
    assertEquals(hs, ByteBuddyUtils.ensureSet(list));
    assertSame(hs, ByteBuddyUtils.ensureHashSet(hs));
    assertEquals(hs, ByteBuddyUtils.ensureHashSet(list));

    LinkedHashSet<String> lhs = new LinkedHashSet<>(list);
    assertSame(lhs, ByteBuddyUtils.ensureLinkedHashSet(lhs));
    assertEquals(lhs, ByteBuddyUtils.ensureLinkedHashSet(list));

    TreeSet<String> ts = new TreeSet<>(list);
    assertSame(ts, ByteBuddyUtils.ensureSortedSet(ts));
    assertEquals(ts, ByteBuddyUtils.ensureSortedSet(list));
    assertSame(ts, ByteBuddyUtils.ensureTreeSet(ts));
    assertEquals(ts, ByteBuddyUtils.ensureTreeSet(list));

    Map<String, Integer> singleton = Collections.singletonMap("k", 1);
    HashMap<String, Integer> hm = new HashMap<>(singleton);
    assertSame(hm, ByteBuddyUtils.ensureHashMap(hm));
    assertEquals(hm, ByteBuddyUtils.ensureHashMap(singleton));
    TransformingMap<String, Integer, String, String> tmHash =
        ByteBuddyUtils.getTransformingMap(hm, k -> k, Object::toString);
    HashMap<String, String> unwrappedHash = ByteBuddyUtils.ensureHashMap(tmHash);
    assertEquals(Collections.singletonMap("k", "1"), unwrappedHash);

    LinkedHashMap<String, Integer> lhm = new LinkedHashMap<>();
    lhm.put("z", 1);
    lhm.put("a", 2);
    assertSame(lhm, ByteBuddyUtils.ensureLinkedHashMap(lhm));
    assertEquals(singleton, ByteBuddyUtils.ensureLinkedHashMap(singleton));
    TransformingMap<String, Integer, String, String> tmLinked =
        ByteBuddyUtils.getTransformingMap(
            lhm,
            (com.google.common.base.Function<String, String>)
                (com.google.common.base.Function) ByteBuddyUtils.IDENTITY_FUNCTION,
            Object::toString);
    LinkedHashMap<String, String> unwrappedLinked = ByteBuddyUtils.ensureLinkedHashMap(tmLinked);
    assertEquals(Arrays.asList("z", "a"), new ArrayList<>(unwrappedLinked.keySet()));

    TreeMap<String, Integer> tree = new TreeMap<>(singleton);
    assertSame(tree, ByteBuddyUtils.ensureSortedMap(tree));
    assertEquals(tree, ByteBuddyUtils.ensureSortedMap(singleton));
    assertSame(tree, ByteBuddyUtils.ensureTreeMap(tree));
    assertEquals(tree, ByteBuddyUtils.ensureTreeMap(singleton));
    // Custom Comparator preservation for non-TreeSet/TreeMap SortedSet/SortedMap inputs.
    TreeSet<String> revSet = new TreeSet<>(Comparator.reverseOrder());
    revSet.addAll(Arrays.asList("a", "b"));
    TreeSet<String> copiedRevSet =
        ByteBuddyUtils.ensureTreeSet(Collections.unmodifiableSortedSet(revSet));
    assertEquals(Arrays.asList("b", "a"), new ArrayList<>(copiedRevSet));
    TreeMap<String, Integer> revMap = new TreeMap<>(Comparator.reverseOrder());
    revMap.put("a", 1);
    revMap.put("b", 2);
    TreeMap<String, Integer> copiedRevMap =
        ByteBuddyUtils.ensureTreeMap(Collections.unmodifiableSortedMap(revMap));
    assertEquals(Arrays.asList("b", "a"), new ArrayList<>(copiedRevMap.keySet()));

    // Null pass-through on all ensure* helpers.
    assertNull(ByteBuddyUtils.ensureLinkedList(null));
    assertNull(ByteBuddyUtils.ensureSet(null));
    assertNull(ByteBuddyUtils.ensureHashSet(null));
    assertNull(ByteBuddyUtils.ensureLinkedHashSet(null));
    assertNull(ByteBuddyUtils.ensureSortedSet(null));
    assertNull(ByteBuddyUtils.ensureTreeSet(null));
    assertNull(ByteBuddyUtils.ensureHashMap(null));
    assertNull(ByteBuddyUtils.ensureLinkedHashMap(null));
    assertNull(ByteBuddyUtils.ensureSortedMap(null));
    assertNull(ByteBuddyUtils.ensureTreeMap(null));
    assertNull(ByteBuddyUtils.ensureConcurrentHashMap(null));
    TransformingMap<String, Integer, String, String> tmTree =
        ByteBuddyUtils.getTransformingMap(tree, k -> k, Object::toString);
    TreeMap<String, String> unwrappedTree = ByteBuddyUtils.ensureTreeMap(tmTree);
    assertEquals(Collections.singletonMap("k", "1"), unwrappedTree);
    // TransformingMap backed by TreeMap into ensureHashMap copies into HashMap.
    assertEquals(Collections.singletonMap("k", "1"), ByteBuddyUtils.ensureHashMap(tmTree));
    // TransformingMap backed by HashMap into ensureTreeMap copies into TreeMap.
    assertEquals(Collections.singletonMap("k", "1"), ByteBuddyUtils.ensureTreeMap(tmHash));

    ConcurrentHashMap<String, Integer> chm = new ConcurrentHashMap<>(singleton);
    assertSame(chm, ByteBuddyUtils.ensureConcurrentHashMap(chm));
    assertEquals(chm, ByteBuddyUtils.ensureConcurrentHashMap(singleton));

    // POJO creator bytecode verification and runtime conversion for all container subtypes.
    TypeDescriptor<ContainerSubtypesPojo> td = TypeDescriptor.of(ContainerSubtypesPojo.class);
    Schema schema = POJOUtils.schemaFromPojoClass(td, JavaFieldTypeSupplier.INSTANCE);
    SchemaUserTypeCreator creator =
        POJOUtils.getSetFieldCreator(
            td, schema, JavaFieldTypeSupplier.INSTANCE, DefaultTypeConversionsFactory.INSTANCE);

    Object[] params = new Object[schema.getFieldCount()];
    ArrayDeque<String> deque = new ArrayDeque<>(list);
    Vector<String> vec = new Vector<>(list);
    Hashtable<String, Integer> ht = new Hashtable<>(singleton);
    CustomStringIterable customIter = new CustomStringIterable(list);
    for (int i = 0; i < schema.getFieldCount(); i++) {
      String name = schema.getField(i).getName();
      switch (name) {
        case "fSet":
        case "fHashSet":
        case "fLinkedHashSet":
        case "fSortedSet":
        case "fNavigableSet":
        case "fTreeSet":
        case "fConvSet":
        case "fLinkedList":
        case "fConvLinkedList":
          params[i] = list;
          break;
        case "fHashMap":
        case "fLinkedHashMap":
        case "fSortedMap":
        case "fNavigableMap":
        case "fTreeMap":
        case "fConcurrentMap":
        case "fConcurrentHashMap":
          params[i] = singleton;
          break;
        case "fConvHashMap":
        case "fConvTreeMap":
          params[i] = Collections.singletonMap("k", "v");
          break;
        case "fQueue":
          params[i] = deque;
          break;
        case "fVector":
          params[i] = vec;
          break;
        case "fHashtable":
          params[i] = ht;
          break;
        case "fCustomIter":
          params[i] = customIter;
          break;
        default:
          throw new AssertionError("Unexpected field: " + name);
      }
    }

    ContainerSubtypesPojo created = (ContainerSubtypesPojo) creator.create(params);
    assertEquals(hs, created.fSet);
    assertEquals(hs, created.fHashSet);
    assertEquals(lhs, created.fLinkedHashSet);
    assertEquals(ts, created.fSortedSet);
    assertEquals(ts, created.fNavigableSet);
    assertEquals(ts, created.fTreeSet);
    assertEquals(2, created.fConvSet.size());
    assertEquals(ll, created.fLinkedList);
    assertEquals("b", created.fConvLinkedList.get(0).toString());
    assertEquals(hm, created.fHashMap);
    assertEquals(new LinkedHashMap<>(singleton), created.fLinkedHashMap);
    assertEquals(tree, created.fSortedMap);
    assertEquals(tree, created.fNavigableMap);
    assertEquals(tree, created.fTreeMap);
    assertEquals(chm, created.fConcurrentMap);
    assertEquals(chm, created.fConcurrentHashMap);
    assertEquals("v", created.fConvHashMap.get("k").toString());
    assertEquals("v", created.fConvTreeMap.get("k").toString());
    assertSame(deque, created.fQueue);
    assertSame(vec, created.fVector);
    assertSame(ht, created.fHashtable);
    assertSame(customIter, created.fCustomIter);

    // Null values short-circuit cleanly.
    ContainerSubtypesPojo allNull =
        (ContainerSubtypesPojo) creator.create(new Object[schema.getFieldCount()]);
    assertNull(allNull.fSet);
    assertNull(allNull.fHashMap);
    assertNull(allNull.fLinkedList);
    assertNull(allNull.fCustomIter);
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
    pojo.idList = new ArrayList<>(Arrays.asList("x", "y"));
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

    // ReadableInstant holding an Instant returns the same Instant without allocating via getter.
    pojo.readableInstant = Instant.ofEpochMilli(555L);
    for (FieldValueGetter<MixedContainerAndInstantPojo, Object> g : getters) {
      if ("readableInstant".equals(g.name())) {
        assertSame(pojo.readableInstant, g.get(pojo));
      }
    }
  }

  enum PackagePrivateEnum {
    ALPHA,
    BETA
  }

  public static class PackagePrivateEnumListPojo {
    public List<PackagePrivateEnum> enums;
    public Color[] colorArray;
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testPackagePrivateEnumListAndArrayTransformFunctionLoading() {
    TypeDescriptor<PackagePrivateEnumListPojo> td =
        TypeDescriptor.of(PackagePrivateEnumListPojo.class);
    Schema schema = POJOUtils.schemaFromPojoClass(td, JavaFieldTypeSupplier.INSTANCE);
    SchemaUserTypeCreator creator =
        POJOUtils.getSetFieldCreator(
            td, schema, JavaFieldTypeSupplier.INSTANCE, DefaultTypeConversionsFactory.INSTANCE);
    Object[] params = new Object[schema.getFieldCount()];
    for (int i = 0; i < schema.getFieldCount(); i++) {
      if ("enums".equals(schema.getField(i).getName())) {
        params[i] = Arrays.asList(0, 1);
      } else {
        params[i] = Arrays.asList(1, 2);
      }
    }
    PackagePrivateEnumListPojo created = (PackagePrivateEnumListPojo) creator.create(params);
    assertEquals(Arrays.asList(PackagePrivateEnum.ALPHA, PackagePrivateEnum.BETA), created.enums);
    assertEquals(2, created.colorArray.length);
    assertSame(Color.GREEN, created.colorArray[0]);
    assertSame(Color.BLUE, created.colorArray[1]);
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

    // Container narrowing conversions (Collection -> Set, Map -> HashMap) must not return identity.
    SerializableFunction<Collection<String>, Set<String>> setFn =
        (SerializableFunction)
            ConvertHelpers.getConvertPrimitive(
                FieldType.array(FieldType.STRING),
                new TypeDescriptor<Set<String>>() {},
                defaultFactory);
    assertEquals(new HashSet<>(Arrays.asList("a", "b")), setFn.apply(Arrays.asList("a", "b")));

    SerializableFunction<Map<String, Integer>, HashMap<String, Integer>> mapFn =
        (SerializableFunction)
            ConvertHelpers.getConvertPrimitive(
                FieldType.map(FieldType.STRING, FieldType.INT32),
                new TypeDescriptor<HashMap<String, Integer>>() {},
                defaultFactory);
    assertEquals(
        new HashMap<>(Collections.singletonMap("k", 7)),
        mapFn.apply(Collections.singletonMap("k", 7)));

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
