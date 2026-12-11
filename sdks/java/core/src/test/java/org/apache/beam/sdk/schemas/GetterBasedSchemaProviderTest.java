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
package org.apache.beam.sdk.schemas;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableMap;
import java.io.Serializable;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.Date;
import org.apache.beam.sdk.schemas.logicaltypes.DateTime;
import org.apache.beam.sdk.schemas.logicaltypes.OneOfType;
import org.apache.beam.sdk.schemas.logicaltypes.PassThroughLogicalType;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.util.SerializableUtils;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithStorage;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Unit tests for {@link SetterBasedCreatorFactory}, {@link CachingFactory}, {@link
 * GetterBasedSchemaProvider}, {@link FromRowUsingCreator}, and {@link JavaBeanSchema} fallback.
 */
@RunWith(JUnit4.class)
public class GetterBasedSchemaProviderTest {

  public static class ProtectedCtorBean {
    private String name;
    private int age;

    protected ProtectedCtorBean() {}

    public String getName() {
      return name;
    }

    public void setName(String name) {
      this.name = name;
    }

    public int getAge() {
      return age;
    }

    public void setAge(int age) {
      this.age = age;
    }
  }

  public static class NoDefaultCtorBean {
    private String name;

    public NoDefaultCtorBean(String name) {
      this.name = name;
    }

    public String getName() {
      return name;
    }

    public void setName(String name) {
      this.name = name;
    }
  }

  private static class NameSetter implements FieldValueSetter<ProtectedCtorBean, String> {
    @Override
    public void set(ProtectedCtorBean object, String value) {
      object.setName(value);
    }

    @Override
    public String name() {
      return "name";
    }
  }

  private static class AgeSetter implements FieldValueSetter<ProtectedCtorBean, Integer> {
    @Override
    public void set(ProtectedCtorBean object, Integer value) {
      object.setAge(value);
    }

    @Override
    public String name() {
      return "age";
    }
  }

  @Test
  public void testSetterBasedCreatorFactoryAndSerialization() {
    Schema schema = Schema.builder().addStringField("name").addInt32Field("age").build();
    SetterBasedCreatorFactory factory =
        new SetterBasedCreatorFactory((td, s) -> Arrays.asList(new NameSetter(), new AgeSetter()));

    SchemaUserTypeCreator creator =
        factory.create(TypeDescriptor.of(ProtectedCtorBean.class), schema);
    ProtectedCtorBean bean = (ProtectedCtorBean) creator.create("alice", 30);
    assertEquals("alice", bean.getName());
    assertEquals(30, bean.getAge());

    // Deserialized creator rebuilds transient cachedCtor lazily.
    SchemaUserTypeCreator cloned = SerializableUtils.clone(creator);
    ProtectedCtorBean bean2 = (ProtectedCtorBean) cloned.create("bob", 40);
    assertEquals("bob", bean2.getName());
    assertEquals(40, bean2.getAge());

    // Missing no-arg constructor fails lazily on create(), not in factory.create().
    SchemaUserTypeCreator badCreator =
        factory.create(TypeDescriptor.of(NoDefaultCtorBean.class), schema);
    assertThrows(RuntimeException.class, () -> badCreator.create("x", 1));
  }

  @Test
  public void testJavaBeanSchemaFallbackAndHashCodes() {
    JavaBeanSchema provider1 = new JavaBeanSchema();
    JavaBeanSchema provider2 = new JavaBeanSchema();
    assertEquals(provider1.hashCode(), provider2.hashCode());
    assertEquals(
        new JavaBeanSchema.GetterTypeSupplier().hashCode(),
        new JavaBeanSchema.GetterTypeSupplier().hashCode());
    assertEquals(
        new JavaBeanSchema.SetterTypeSupplier().hashCode(),
        new JavaBeanSchema.SetterTypeSupplier().hashCode());

    // Protected no-arg ctor causes JavaBeanUtils.getSetterCreator to return null, exercising
    // JavaBeanSchema's fallback to SetterBasedCreatorFactory.
    TypeDescriptor<ProtectedCtorBean> td = TypeDescriptor.of(ProtectedCtorBean.class);
    Schema schema = provider1.schemaFor(td);
    SerializableFunction<Row, ProtectedCtorBean> fromRow = provider1.fromRowFunction(td);
    ProtectedCtorBean created =
        fromRow.apply(
            Row.withSchema(schema).withFieldValue("name", "eve").withFieldValue("age", 9).build());
    assertEquals("eve", created.getName());
    assertEquals(9, created.getAge());
  }

  @Test
  public void testCachingFactoryMonomorphicAndPolymorphicTransitions() {
    Schema schema = Schema.builder().addStringField("s").build();
    AtomicInteger calls = new AtomicInteger();
    CachingFactory<String> factory =
        new CachingFactory<>(
            (td, s) -> td.getRawType().getSimpleName() + "-" + calls.incrementAndGet());

    TypeDescriptor<String> strTd1 = TypeDescriptor.of(String.class);
    TypeDescriptor<String> strTd2 = new TypeDescriptor<String>() {};
    TypeDescriptor<Integer> intTd = TypeDescriptor.of(Integer.class);
    TypeDescriptor<Long> longTd = TypeDescriptor.of(Long.class);

    // Initial miss populates cache + monomorphic fast slot.
    String v1 = factory.create(strTd1, schema);
    assertEquals("String-1", v1);
    // Same reference fast-slot hit.
    assertSame(v1, factory.create(strTd1, schema));
    // Distinct equal TypeDescriptor fast-slot hit.
    assertSame(v1, factory.create(strTd2, schema));
    assertEquals(1, calls.get());

    // Second distinct type transitions fast slot to POLYMORPHIC on miss.
    String v2 = factory.create(intTd, schema);
    assertEquals("Integer-2", v2);
    assertSame(v1, factory.create(strTd1, schema));
    assertSame(v2, factory.create(intTd, schema));
    // Third type stays POLYMORPHIC.
    assertEquals("Long-3", factory.create(longTd, schema));
    assertEquals(3, calls.get());

    // Serializable factory rebuilds transient fields after clone.
    CachingFactory<String> serializableFactory =
        new CachingFactory<>(
            (Factory<String> & Serializable) (td, s) -> td.getRawType().getSimpleName());
    assertEquals("String", serializableFactory.create(strTd1, schema));
    CachingFactory<String> cloned = SerializableUtils.clone(serializableFactory);
    assertEquals("String", cloned.create(strTd1, schema));
  }

  private static class IdentityStringLogicalType extends PassThroughLogicalType<String> {
    IdentityStringLogicalType() {
      super("test:identity_string", FieldType.STRING, "", FieldType.STRING);
    }
  }

  private static class CustomHolder implements Serializable {
    final @Nullable Object[] values;

    CustomHolder(@Nullable Object... values) {
      this.values = values;
    }
  }

  private static class InnerHolder extends CustomHolder {
    InnerHolder(@Nullable Object... values) {
      super(values);
    }
  }

  private static class CustomProvider extends GetterBasedSchemaProvider {
    private final Schema schema;
    private final List<FieldValueTypeInformation> typeInfos;

    CustomProvider(Schema schema, List<FieldValueTypeInformation> typeInfos) {
      this.schema = schema;
      this.typeInfos = typeInfos;
    }

    @Override
    public <T> Schema schemaFor(TypeDescriptor<T> typeDescriptor) {
      return schema;
    }

    @Override
    public List<FieldValueGetter> fieldValueGetters(TypeDescriptor targetTypeDescriptor, Schema s) {
      List<FieldValueGetter> getters = new java.util.ArrayList<>(s.getFieldCount());
      for (int i = 0; i < s.getFieldCount(); i++) {
        final int idx = i;
        final String name = s.getField(i).getName();
        getters.add(
            new FieldValueGetter<CustomHolder, Object>() {
              @Override
              public @Nullable Object get(CustomHolder object) {
                return object.values[idx];
              }

              @Override
              public String name() {
                return name;
              }
            });
      }
      return getters;
    }

    @Override
    public List<FieldValueTypeInformation> fieldValueTypeInformations(
        TypeDescriptor targetTypeDescriptor, Schema s) {
      return typeInfos;
    }

    @Override
    public SchemaUserTypeCreator schemaTypeCreator(TypeDescriptor targetTypeDescriptor, Schema s) {
      return CustomHolder::new;
    }

    @Override
    public List<FieldValueGetter> fieldValueGetters(Class<?> targetClass, Schema s) {
      return fieldValueGetters(TypeDescriptor.of(targetClass), s);
    }

    @Override
    public List<FieldValueTypeInformation> fieldValueTypeInformations(
        Class<?> targetClass, Schema s) {
      return fieldValueTypeInformations(TypeDescriptor.of(targetClass), s);
    }

    @Override
    public SchemaUserTypeCreator schemaTypeCreator(Class<?> targetClass, Schema s) {
      return schemaTypeCreator(TypeDescriptor.of(targetClass), s);
    }
  }

  private static FieldValueTypeInformation info(String name, TypeDescriptor<?> td) {
    return FieldValueTypeInformation.builder()
        .setName(name)
        .setNullable(true)
        .setType(td)
        .setRawType(td.getRawType())
        .setOneOfTypes(Collections.emptyMap())
        .build();
  }

  private static FieldValueTypeInformation oneOfInfo(
      String name, Map<String, FieldValueTypeInformation> cases) {
    return FieldValueTypeInformation.builder()
        .setName(name)
        .setNullable(true)
        .setType(TypeDescriptor.of(OneOfType.Value.class))
        .setRawType(OneOfType.Value.class)
        .setOneOfTypes(cases)
        .build();
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testOneOfDenseAndSparseAndContainersInProviderAndFromRow() {
    Date dateLogical = new Date();
    IdentityStringLogicalType idLogical = new IdentityStringLogicalType();

    OneOfType denseOneOf =
        OneOfType.create(
            Arrays.asList(
                Field.of("plain", FieldType.STRING),
                Field.of("dateCase", FieldType.logicalType(dateLogical)),
                Field.of("idCase", FieldType.logicalType(idLogical))),
            ImmutableMap.of("plain", 0, "dateCase", 1, "idCase", 2));

    OneOfType sparseOneOf =
        OneOfType.create(
            Arrays.asList(
                Field.of("plain", FieldType.STRING),
                Field.of("dateCase", FieldType.logicalType(dateLogical))),
            ImmutableMap.of("plain", 0, "dateCase", 500));

    Schema innerSchema = Schema.builder().addStringField("inner").build();
    Schema schema =
        Schema.builder()
            .addNullableField("dense", FieldType.logicalType(denseOneOf))
            .addNullableField("sparse", FieldType.logicalType(sparseOneOf))
            .addNullableField(
                "valConvMap", FieldType.map(FieldType.STRING, FieldType.logicalType(dateLogical)))
            .addNullableField(
                "keyConvMap", FieldType.map(FieldType.logicalType(dateLogical), FieldType.STRING))
            .addNullableField("dateList", FieldType.array(FieldType.logicalType(dateLogical)))
            .addNullableField("dateSet", FieldType.array(FieldType.logicalType(dateLogical)))
            .addNullableField("dateIter", FieldType.iterable(FieldType.logicalType(dateLogical)))
            .addNullableField("nested", FieldType.row(innerSchema))
            .build();

    FieldValueTypeInformation dateElemInfo = info("elem", TypeDescriptor.of(Long.class));
    FieldValueTypeInformation strElemInfo = info("elem", TypeDescriptor.of(String.class));
    Map<String, FieldValueTypeInformation> denseCases =
        ImmutableMap.of(
            "plain", info("plain", TypeDescriptor.of(String.class)),
            "dateCase", info("dateCase", TypeDescriptor.of(Long.class)),
            "idCase", info("idCase", TypeDescriptor.of(String.class)));
    Map<String, FieldValueTypeInformation> sparseCases =
        ImmutableMap.of(
            "plain", info("plain", TypeDescriptor.of(String.class)),
            "dateCase", info("dateCase", TypeDescriptor.of(Long.class)));

    List<FieldValueTypeInformation> infos =
        Arrays.asList(
            oneOfInfo("dense", denseCases),
            oneOfInfo("sparse", sparseCases),
            info("valConvMap", new TypeDescriptor<Map<String, Long>>() {}).toBuilder()
                .setMapKeyType(strElemInfo)
                .setMapValueType(dateElemInfo)
                .build(),
            info("keyConvMap", new TypeDescriptor<Map<Long, String>>() {}).toBuilder()
                .setMapKeyType(dateElemInfo)
                .setMapValueType(strElemInfo)
                .build(),
            info("dateList", new TypeDescriptor<List<Long>>() {}).toBuilder()
                .setElementType(dateElemInfo)
                .build(),
            info("dateSet", new TypeDescriptor<Set<Long>>() {}).toBuilder()
                .setElementType(dateElemInfo)
                .build(),
            info("dateIter", new TypeDescriptor<Iterable<Long>>() {}).toBuilder()
                .setElementType(dateElemInfo)
                .build(),
            info("nested", TypeDescriptor.of(InnerHolder.class)));

    CustomProvider innerAwareProvider =
        new CustomProvider(schema, infos) {
          @Override
          public List<FieldValueTypeInformation> fieldValueTypeInformations(
              TypeDescriptor targetTypeDescriptor, Schema s) {
            if (s.equals(innerSchema)) {
              return Collections.singletonList(info("inner", TypeDescriptor.of(String.class)));
            }
            return infos;
          }

          @Override
          public SchemaUserTypeCreator schemaTypeCreator(
              TypeDescriptor targetTypeDescriptor, Schema s) {
            if (s.equals(innerSchema) || targetTypeDescriptor.getRawType() == InnerHolder.class) {
              return InnerHolder::new;
            }
            return CustomHolder::new;
          }
        };

    assertEquals(innerAwareProvider.getClass().hashCode(), innerAwareProvider.hashCode());
    TypeDescriptor<CustomHolder> td = TypeDescriptor.of(CustomHolder.class);
    GetterBasedSchemaProvider.ToRowWithValueGetters<CustomHolder> toRow =
        (GetterBasedSchemaProvider.ToRowWithValueGetters<CustomHolder>)
            innerAwareProvider.toRowFunction(td);
    assertSame(innerAwareProvider, toRow.getOuter());
    assertEquals(schema, toRow.getSchema());
    assertEquals(td, toRow.getTargetType());

    FromRowUsingCreator<CustomHolder> fromRow =
        (FromRowUsingCreator<CustomHolder>) innerAwareProvider.fromRowFunction(td);
    assertEquals(td, fromRow.getTypeDescriptor());
    assertSame(innerAwareProvider, fromRow.getSchemaProvider());
    assertNull(fromRow.apply(null));

    LocalDate d = LocalDate.of(2026, 4, 20);
    Long epochDay = d.toEpochDay();
    Map<String, @Nullable Long> valMap = new HashMap<>();
    valMap.put("k", epochDay);
    valMap.put("n", null);
    Map<@Nullable Long, String> keyMap = new HashMap<>();
    keyMap.put(epochDay, "v");
    keyMap.put(null, "nv");
    Set<Long> dateSet = new LinkedHashSet<>(Collections.singletonList(epochDay));

    // Dense identity case + sparse converted case.
    OneOfType.Value densePlain = denseOneOf.createValue("plain", "hello");
    OneOfType.Value sparseDate = sparseOneOf.createValue("dateCase", epochDay);
    CustomHolder holder =
        new CustomHolder(
            densePlain,
            sparseDate,
            valMap,
            keyMap,
            Collections.singletonList(epochDay),
            dateSet,
            Collections.singletonList(epochDay),
            new InnerHolder("in"));
    Row rowWithGetters = toRow.apply(holder);
    // Second apply hits cachedGetters fast path.
    assertNotNull(toRow.apply(holder));
    assertSame(densePlain, rowWithGetters.getValue("dense"));
    assertEquals(d, ((OneOfType.Value) rowWithGetters.getValue("sparse")).getValue());
    assertEquals(d, ((Map<String, LocalDate>) rowWithGetters.getValue("valConvMap")).get("k"));
    assertNull(((Map<String, LocalDate>) rowWithGetters.getValue("valConvMap")).get("n"));
    assertEquals("v", ((Map<LocalDate, String>) rowWithGetters.getValue("keyConvMap")).get(d));
    assertEquals(
        Collections.singletonList(d),
        new java.util.ArrayList<>(rowWithGetters.getArray("dateList")));
    assertEquals(1, ((Collection<?>) rowWithGetters.getArray("dateSet")).size());
    assertEquals(d, rowWithGetters.getIterable("dateIter").iterator().next());
    assertEquals("in", rowWithGetters.getRow("nested").getString("inner"));

    // RowWithGetters identity shortcut (same target type).
    assertSame(holder, fromRow.apply(rowWithGetters));

    // Dense converted case + dense unchanged (PassThroughLogicalType) case.
    CustomHolder holder2 =
        new CustomHolder(
            denseOneOf.createValue("dateCase", epochDay),
            sparseOneOf.createValue("plain", "sp"),
            valMap,
            keyMap,
            Collections.singletonList(epochDay),
            dateSet,
            Collections.singletonList(epochDay),
            new InnerHolder("in2"));
    Row r2 = toRow.apply(holder2);
    assertEquals(d, ((OneOfType.Value) r2.getValue("dense")).getValue());
    assertEquals("sp", ((OneOfType.Value) r2.getValue("sparse")).getValue());

    OneOfType.Value idVal = denseOneOf.createValue("idCase", "same");
    Row r3 = toRow.apply(new CustomHolder(idVal, null, null, null, null, null, null, null));
    assertSame(idVal, r3.getValue("dense"));

    // Missing OneOf case ID throws IllegalStateException in GetOneOf and ConvertOneOf.
    OneOfType.Value invalidDense =
        denseOneOf.createValue(denseOneOf.getCaseEnumType().valueOf(99), "x");
    Row badRow =
        toRow.apply(new CustomHolder(invalidDense, null, null, null, null, null, null, null));
    assertThrows(IllegalStateException.class, () -> badRow.getValue("dense"));

    // Convert from RowWithStorage (with conversions) through FromRowUsingCreator.
    Map<String, LocalDate> rowValMap = Collections.singletonMap("k", d);
    Map<LocalDate, String> rowKeyMap = Collections.singletonMap(d, "v");
    Row storageRow =
        Row.attachValues(
            schema,
            denseOneOf.createValue("dateCase", d),
            sparseOneOf.createValue("dateCase", d),
            rowValMap,
            rowKeyMap,
            Collections.singletonList(d),
            Collections.singletonList(d),
            Collections.singletonList(d),
            Row.attachValues(innerSchema, "in"));
    CustomHolder decoded = fromRow.apply(storageRow);
    assertEquals(epochDay, ((OneOfType.Value) decoded.values[0]).getValue());
    assertEquals(epochDay, ((OneOfType.Value) decoded.values[1]).getValue());
    assertEquals(epochDay, ((Map<String, Long>) decoded.values[2]).get("k"));
    assertEquals("v", ((Map<Long, String>) decoded.values[3]).get(epochDay));

    // Identity + unchanged ConvertOneOf cases from RowWithStorage.
    Row storageId =
        Row.attachValues(
            schema,
            densePlain,
            sparseOneOf.createValue("plain", "sp"),
            null,
            null,
            null,
            null,
            null,
            null);
    CustomHolder decodedId = fromRow.apply(storageId);
    assertSame(densePlain, decodedId.values[0]);

    Row storageUnchanged =
        Row.attachValues(schema, idVal, null, null, null, null, null, null, null);
    assertSame(idVal, fromRow.apply(storageUnchanged).values[0]);

    Row storageBadCase =
        Row.attachValues(schema, invalidDense, null, null, null, null, null, null, null);
    assertThrows(IllegalStateException.class, () -> fromRow.apply(storageBadCase));

    // Non-RowWithStorage row (RowWithGetters with mismatched TypeDescriptor) exercises non-array
    // loop in FromRowUsingCreator (with conversions).
    Row otherGetterRow =
        Row.withSchema(schema)
            .withFieldValueGetters(
                (t, s) -> (List) innerAwareProvider.fieldValueGetters(td, s),
                holder,
                TypeDescriptor.of(Object.class));
    assertNotNull(otherGetterRow);
    Row convertedOtherGetterRow =
        Row.withFieldValueGetters(
            schema,
            Arrays.asList(
                getterFor("dense", storageRow.getValue(0)),
                getterFor("sparse", storageRow.getValue(1)),
                getterFor("valConvMap", storageRow.getValue(2)),
                getterFor("keyConvMap", storageRow.getValue(3)),
                getterFor("dateList", storageRow.getValue(4)),
                getterFor("dateSet", storageRow.getValue(5)),
                getterFor("dateIter", storageRow.getValue(6)),
                getterFor("nested", storageRow.getValue(7))),
            new Object(),
            TypeDescriptor.of(Object.class));
    CustomHolder decodedFromNonStorage = fromRow.apply(convertedOtherGetterRow);
    assertEquals(epochDay, ((OneOfType.Value) decodedFromNonStorage.values[0]).getValue());

    // Zero-conversion FromRowUsingCreator on both RowWithStorage and non-RowWithStorage Row.
    CustomProvider simpleProvider =
        new CustomProvider(
            innerSchema, Collections.singletonList(info("inner", TypeDescriptor.of(String.class))));
    SerializableFunction<Row, CustomHolder> simpleFromRow = simpleProvider.fromRowFunction(td);
    assertEquals("a", simpleFromRow.apply(Row.attachValues(innerSchema, "a")).values[0]);
    Row nonStorageSimple =
        Row.withFieldValueGetters(
            innerSchema,
            Collections.singletonList(getterFor("inner", "b")),
            new Object(),
            TypeDescriptor.of(Object.class));
    assertEquals("b", simpleFromRow.apply(nonStorageSimple).values[0]);
  }

  private static FieldValueGetter<Object, Object> getterFor(String name, @Nullable Object value) {
    return new FieldValueGetter<Object, Object>() {
      @Override
      public @Nullable Object get(Object object) {
        return value;
      }

      @Override
      public String name() {
        return name;
      }
    };
  }

  public static class SimpleDatePojo {
    public LocalDate date;
  }

  @Test
  public void testDirectLogicalTypePassThroughInJavaFieldSchema() {
    JavaFieldSchema provider = new JavaFieldSchema();
    TypeDescriptor<SimpleDatePojo> td = TypeDescriptor.of(SimpleDatePojo.class);
    Schema schema = provider.schemaFor(td);
    SimpleDatePojo pojo = new SimpleDatePojo();
    pojo.date = LocalDate.of(2026, 9, 1);

    Row row = provider.toRowFunction(td).apply(pojo);
    assertSame(pojo.date, row.getLogicalTypeValue("date", LocalDate.class));

    // FromRowUsingCreator passes LocalDate straight through without toBaseType round-trip.
    Row storage = Row.attachValues(schema, pojo.date);
    SimpleDatePojo decoded = provider.fromRowFunction(td).apply(storage);
    assertSame(pojo.date, decoded.date);

    // Verify GetRawPassThrough getRaw() and name() via provider's getter factory.
    assertTrue(row.getSchema().hasField("date"));
    assertEquals(pojo.date, row.getValue(0));
  }

  public static class ChildPojo {
    public String name;
  }

  public static class ParentWithChildListPojo {
    public List<ChildPojo> children;
  }

  public static class DateTimePojo {
    public LocalDateTime ts;
  }

  @Test
  public void testListOfNestedPojoIsEagerlyMaterializedAndMutable() {
    JavaFieldSchema provider = new JavaFieldSchema();
    TypeDescriptor<ParentWithChildListPojo> td = TypeDescriptor.of(ParentWithChildListPojo.class);
    Schema schema = provider.schemaFor(td);
    Schema childSchema =
        schema.getField("children").getType().getCollectionElementType().getRowSchema();

    Row row =
        Row.withSchema(schema)
            .attachValues(
                Collections.singletonList(
                    Collections.singletonList(Row.attachValues(childSchema, "c0"))));
    ParentWithChildListPojo decoded = provider.fromRowFunction(td).apply(row);
    assertTrue(decoded.children instanceof ArrayList);
    // Repeated reads return the exact same object (not a lazy Lists.transform re-allocating).
    ChildPojo first = decoded.children.get(0);
    assertSame(first, decoded.children.get(0));
    first.name = "mutated";
    assertEquals("mutated", decoded.children.get(0).name);
    // Returned list is mutable (matches master Lists.newArrayList behavior).
    ChildPojo second = new ChildPojo();
    second.name = "c1";
    decoded.children.add(second);
    assertEquals(2, decoded.children.size());
  }

  private static final TypeDescriptor<List<Long>> LONG_LIST_TD =
      new TypeDescriptor<List<Long>>() {};
  private static final TypeDescriptor<Iterable<Long>> LONG_ITER_TD =
      new TypeDescriptor<Iterable<Long>>() {};

  @Test
  public void testRowWithGettersCollectionAndIterableAreSerializable() {
    Date dateLogical = new Date();
    Schema schema =
        Schema.builder()
            .addArrayField("dateList", FieldType.logicalType(dateLogical))
            .addIterableField("dateIter", FieldType.logicalType(dateLogical))
            .build();
    List<FieldValueTypeInformation> infos =
        Arrays.asList(
            info("dateList", LONG_LIST_TD).toBuilder()
                .setElementType(info("elem", TypeDescriptor.of(Long.class)))
                .build(),
            info("dateIter", LONG_ITER_TD).toBuilder()
                .setElementType(info("elem", TypeDescriptor.of(Long.class)))
                .build());
    CustomProvider provider = new CustomProvider(schema, infos);
    TypeDescriptor<CustomHolder> td = TypeDescriptor.of(CustomHolder.class);

    LocalDate d = LocalDate.of(2026, 7, 4);
    long epochDay = dateLogical.toBaseType(d);
    CustomHolder holder =
        new CustomHolder(
            new Object[] {
              Collections.singletonList(epochDay), Collections.singletonList(epochDay)
            });
    Row rowWithGetters = provider.toRowFunction(td).apply(holder);
    Row cloned = SerializableUtils.clone(rowWithGetters);
    assertEquals(Collections.singletonList(d), new ArrayList<>(cloned.getArray("dateList")));
    assertEquals(d, cloned.getIterable("dateIter").iterator().next());
  }

  @Test
  public void testGetLogicalInputTypeGetRawDoesNotBypassDateTimePrecisionValidation() {
    Schema millisSchema = Schema.builder().addLogicalTypeField("ts", DateTime.MILLIS).build();
    JavaFieldSchema provider =
        new JavaFieldSchema() {
          @Override
          public <T> Schema schemaFor(TypeDescriptor<T> typeDescriptor) {
            return millisSchema;
          }
        };
    TypeDescriptor<DateTimePojo> td = TypeDescriptor.of(DateTimePojo.class);
    DateTimePojo bad = new DateTimePojo();
    bad.ts = LocalDateTime.of(2026, 1, 1, 12, 0, 0, 123_456_789);
    Row row = provider.toRowFunction(td).apply(bad);
    assertThrows(IllegalArgumentException.class, () -> row.getValue(0));
    assertThrows(IllegalArgumentException.class, row::getValues);
  }

  @Test
  public void testCustomProviderDoesNotReceiveMutableRowWithStorageBackingArray() {
    Schema schema = Schema.builder().addStringField("s").build();
    CustomProvider provider =
        new CustomProvider(
            schema, Collections.singletonList(info("s", TypeDescriptor.of(String.class))));
    TypeDescriptor<CustomHolder> td = TypeDescriptor.of(CustomHolder.class);
    RowWithStorage storage =
        (RowWithStorage) Row.attachValues(schema, (Object[]) new String[] {"orig"});
    CustomHolder decoded = provider.fromRowFunction(td).apply(storage);
    assertNotSame(storage.getRawArray(), decoded.values);
    assertEquals(Object[].class, decoded.values.getClass());
    decoded.values[0] = 123;
    assertEquals("orig", storage.getString(0));
  }

  public static class UncreatableNestedPojo {
    public String value;

    public UncreatableNestedPojo(String value) {
      this.value = value;
    }
  }

  public static class OuterWithNullableUncreatablePojo {
    public String id;
    public @Nullable UncreatableNestedPojo nested;
  }

  @Test
  public void testNullNestedRowDoesNotEagerlyCompileNestedCreator() {
    JavaFieldSchema provider = new JavaFieldSchema();
    TypeDescriptor<OuterWithNullableUncreatablePojo> td =
        TypeDescriptor.of(OuterWithNullableUncreatablePojo.class);
    Schema schema = provider.schemaFor(td);
    Row rowWithNullNested = Row.withSchema(schema).withFieldValue("id", "ok").build();
    OuterWithNullableUncreatablePojo decoded =
        provider.fromRowFunction(td).apply(rowWithNullNested);
    assertEquals("ok", decoded.id);
    assertNull(decoded.nested);
  }

  @Test
  public void testAllIdentityOneOfFromRowUsingCreator() {
    OneOfType plainOneOf =
        OneOfType.create(Field.of("s", FieldType.STRING), Field.of("i", FieldType.INT64));
    Schema schema = Schema.builder().addLogicalTypeField("choice", plainOneOf).build();
    Map<String, FieldValueTypeInformation> cases =
        ImmutableMap.of(
            "s", info("s", TypeDescriptor.of(String.class)),
            "i", info("i", TypeDescriptor.of(Long.class)));
    CustomProvider provider =
        new CustomProvider(schema, Collections.singletonList(oneOfInfo("choice", cases)));
    TypeDescriptor<CustomHolder> td = TypeDescriptor.of(CustomHolder.class);
    OneOfType.Value val = plainOneOf.createValue("s", "hello");
    CustomHolder decoded = provider.fromRowFunction(td).apply(Row.attachValues(schema, val));
    assertSame(val, decoded.values[0]);
  }
}
