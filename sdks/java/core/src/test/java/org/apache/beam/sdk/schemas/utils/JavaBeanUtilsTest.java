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

import static org.apache.beam.sdk.schemas.utils.TestJavaBeans.BEAN_WITH_BOXED_FIELDS_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestJavaBeans.BEAN_WITH_BYTE_ARRAY_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestJavaBeans.JAVA_TIME_BEAN_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestJavaBeans.NESTED_ARRAY_BEAN_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestJavaBeans.NESTED_BEAN_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestJavaBeans.NESTED_COLLECTION_BEAN_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestJavaBeans.NESTED_MAP_BEAN_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestJavaBeans.PRIMITIVE_ARRAY_BEAN_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestJavaBeans.PRIMITIVE_MAP_BEAN_SCHEMA;
import static org.apache.beam.sdk.schemas.utils.TestJavaBeans.SIMPLE_BEAN_SCHEMA;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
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
import org.apache.beam.sdk.schemas.FieldValueGetter;
import org.apache.beam.sdk.schemas.FieldValueSetter;
import org.apache.beam.sdk.schemas.FieldValueTypeInformation;
import org.apache.beam.sdk.schemas.JavaBeanSchema;
import org.apache.beam.sdk.schemas.JavaBeanSchema.GetterTypeSupplier;
import org.apache.beam.sdk.schemas.JavaBeanSchema.SetterTypeSupplier;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.SchemaUserTypeCreator;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.DefaultTypeConversionsFactory;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.DirectLogicalTypeGetter;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.BeanWithBoxedFields;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.BeanWithByteArray;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.JavaTimeBean;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.NestedArrayBean;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.NestedBean;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.NestedCollectionBean;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.NestedMapBean;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.NullableBean;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.PrimitiveArrayBean;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.PrimitiveMapBean;
import org.apache.beam.sdk.schemas.utils.TestJavaBeans.SimpleBean;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.joda.time.DateTime;
import org.junit.Test;

/** Tests for the {@link JavaBeanUtils} class. */
@SuppressWarnings({
  "rawtypes", // TODO(https://github.com/apache/beam/issues/20447)
})
public class JavaBeanUtilsTest {
  @Test
  public void testNullable() {
    Schema schema =
        JavaBeanUtils.schemaFromJavaBeanClass(
            new TypeDescriptor<NullableBean>() {}, GetterTypeSupplier.INSTANCE);
    assertTrue(schema.getField("str").getType().getNullable());
    assertFalse(schema.getField("anInt").getType().getNullable());
  }

  @Test
  public void testSimpleBean() {
    Schema schema =
        JavaBeanUtils.schemaFromJavaBeanClass(
            new TypeDescriptor<SimpleBean>() {}, GetterTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(SIMPLE_BEAN_SCHEMA, schema);
  }

  @Test
  public void testJavaTimeBean() {
    Schema schema =
        JavaBeanUtils.schemaFromJavaBeanClass(
            new TypeDescriptor<JavaTimeBean>() {}, GetterTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(JAVA_TIME_BEAN_SCHEMA, schema);
  }

  @Test
  public void testNestedBean() {
    Schema schema =
        JavaBeanUtils.schemaFromJavaBeanClass(
            new TypeDescriptor<NestedBean>() {}, GetterTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(NESTED_BEAN_SCHEMA, schema);
  }

  @Test
  public void testPrimitiveArray() {
    Schema schema =
        JavaBeanUtils.schemaFromJavaBeanClass(
            new TypeDescriptor<PrimitiveArrayBean>() {}, GetterTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(PRIMITIVE_ARRAY_BEAN_SCHEMA, schema);
  }

  @Test
  public void testNestedArray() {
    Schema schema =
        JavaBeanUtils.schemaFromJavaBeanClass(
            new TypeDescriptor<NestedArrayBean>() {}, GetterTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(NESTED_ARRAY_BEAN_SCHEMA, schema);
  }

  @Test
  public void testNestedCollection() {
    Schema schema =
        JavaBeanUtils.schemaFromJavaBeanClass(
            new TypeDescriptor<NestedCollectionBean>() {}, GetterTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(NESTED_COLLECTION_BEAN_SCHEMA, schema);
  }

  @Test
  public void testPrimitiveMap() {
    Schema schema =
        JavaBeanUtils.schemaFromJavaBeanClass(
            new TypeDescriptor<PrimitiveMapBean>() {}, GetterTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(PRIMITIVE_MAP_BEAN_SCHEMA, schema);
  }

  @Test
  public void testNestedMap() {
    Schema schema =
        JavaBeanUtils.schemaFromJavaBeanClass(
            new TypeDescriptor<NestedMapBean>() {}, GetterTypeSupplier.INSTANCE);
    SchemaTestUtils.assertSchemaEquivalent(NESTED_MAP_BEAN_SCHEMA, schema);
  }

  @Test
  public void testGeneratedSimpleGetters() {
    SimpleBean simpleBean = new SimpleBean();
    simpleBean.setStr("field1");
    simpleBean.setaByte((byte) 41);
    simpleBean.setaShort((short) 42);
    simpleBean.setAnInt(43);
    simpleBean.setaLong(44);
    simpleBean.setaBoolean(true);
    simpleBean.setDateTime(DateTime.parse("1979-03-14"));
    simpleBean.setInstant(DateTime.parse("1979-03-15").toInstant());
    simpleBean.setBytes("bytes1".getBytes(StandardCharsets.UTF_8));
    simpleBean.setByteBuffer(ByteBuffer.wrap("bytes2".getBytes(StandardCharsets.UTF_8)));
    simpleBean.setBigDecimal(new BigDecimal(42));
    simpleBean.setStringBuilder(new StringBuilder("stringBuilder"));

    List<FieldValueGetter<@NonNull SimpleBean, Object>> getters =
        JavaBeanUtils.getGetters(
            new TypeDescriptor<SimpleBean>() {},
            SIMPLE_BEAN_SCHEMA,
            new GetterTypeSupplier(),
            new DefaultTypeConversionsFactory());
    assertEquals(12, getters.size());
    assertEquals("str", getters.get(0).name());

    assertEquals("field1", getters.get(0).get(simpleBean));
    assertEquals((byte) 41, getters.get(1).get(simpleBean));
    assertEquals((short) 42, getters.get(2).get(simpleBean));
    assertEquals((int) 43, getters.get(3).get(simpleBean));
    assertEquals((long) 44, getters.get(4).get(simpleBean));
    assertTrue((Boolean) getters.get(5).get(simpleBean));
    assertEquals(DateTime.parse("1979-03-14").toInstant(), getters.get(6).get(simpleBean));
    assertEquals(DateTime.parse("1979-03-15").toInstant(), getters.get(7).get(simpleBean));
    assertArrayEquals(
        "Unexpected bytes",
        "bytes1".getBytes(StandardCharsets.UTF_8),
        (byte[]) getters.get(8).get(simpleBean));
    assertArrayEquals(
        "Unexpected bytes",
        "bytes2".getBytes(StandardCharsets.UTF_8),
        (byte[]) getters.get(9).get(simpleBean));
    assertEquals(new BigDecimal(42), getters.get(10).get(simpleBean));
    assertEquals("stringBuilder", getters.get(11).get(simpleBean).toString());
  }

  @Test
  public void testGeneratedSimpleSetters() {
    SimpleBean simpleBean = new SimpleBean();
    List<FieldValueSetter> setters =
        JavaBeanUtils.getSetters(
            new TypeDescriptor<SimpleBean>() {},
            SIMPLE_BEAN_SCHEMA,
            new SetterTypeSupplier(),
            new DefaultTypeConversionsFactory());
    assertEquals(12, setters.size());

    setters.get(0).set(simpleBean, "field1");
    setters.get(1).set(simpleBean, (byte) 41);
    setters.get(2).set(simpleBean, (short) 42);
    setters.get(3).set(simpleBean, (int) 43);
    setters.get(4).set(simpleBean, (long) 44);
    setters.get(5).set(simpleBean, true);
    setters.get(6).set(simpleBean, DateTime.parse("1979-03-14").toInstant());
    setters.get(7).set(simpleBean, DateTime.parse("1979-03-15").toInstant());
    setters.get(8).set(simpleBean, "bytes1".getBytes(StandardCharsets.UTF_8));
    setters.get(9).set(simpleBean, "bytes2".getBytes(StandardCharsets.UTF_8));
    setters.get(10).set(simpleBean, new BigDecimal(42));
    setters.get(11).set(simpleBean, "stringBuilder");

    assertEquals("field1", simpleBean.getStr());
    assertEquals((byte) 41, simpleBean.getaByte());
    assertEquals((short) 42, simpleBean.getaShort());
    assertEquals((int) 43, simpleBean.getAnInt());
    assertEquals((long) 44, simpleBean.getaLong());
    assertTrue(simpleBean.isaBoolean());
    assertEquals(DateTime.parse("1979-03-14"), simpleBean.getDateTime());
    assertEquals(DateTime.parse("1979-03-15").toInstant(), simpleBean.getInstant());
    assertArrayEquals(
        "Unexpected bytes", "bytes1".getBytes(StandardCharsets.UTF_8), simpleBean.getBytes());
    assertEquals(
        ByteBuffer.wrap("bytes2".getBytes(StandardCharsets.UTF_8)), simpleBean.getByteBuffer());
    assertEquals(new BigDecimal(42), simpleBean.getBigDecimal());
    assertEquals("stringBuilder", simpleBean.getStringBuilder().toString());
  }

  @Test
  public void testGeneratedSimpleBoxedGetters() {
    BeanWithBoxedFields bean = new BeanWithBoxedFields();
    bean.setaByte((byte) 41);
    bean.setaShort((short) 42);
    bean.setAnInt(43);
    bean.setaLong(44L);
    bean.setaBoolean(true);

    List<FieldValueGetter<@NonNull BeanWithBoxedFields, Object>> getters =
        JavaBeanUtils.getGetters(
            new TypeDescriptor<BeanWithBoxedFields>() {},
            BEAN_WITH_BOXED_FIELDS_SCHEMA,
            new JavaBeanSchema.GetterTypeSupplier(),
            new DefaultTypeConversionsFactory());
    assertEquals((byte) 41, getters.get(0).get(bean));
    assertEquals((short) 42, getters.get(1).get(bean));
    assertEquals((int) 43, getters.get(2).get(bean));
    assertEquals((long) 44, getters.get(3).get(bean));
    assertTrue((Boolean) getters.get(4).get(bean));
  }

  @Test
  public void testGeneratedSimpleBoxedSetters() {
    BeanWithBoxedFields bean = new BeanWithBoxedFields();
    List<FieldValueSetter> setters =
        JavaBeanUtils.getSetters(
            new TypeDescriptor<BeanWithBoxedFields>() {},
            BEAN_WITH_BOXED_FIELDS_SCHEMA,
            new SetterTypeSupplier(),
            new DefaultTypeConversionsFactory());

    setters.get(0).set(bean, (byte) 41);
    setters.get(1).set(bean, (short) 42);
    setters.get(2).set(bean, (int) 43);
    setters.get(3).set(bean, (long) 44);
    setters.get(4).set(bean, true);

    assertEquals((byte) 41, bean.getaByte().byteValue());
    assertEquals((short) 42, bean.getaShort().shortValue());
    assertEquals((int) 43, bean.getAnInt().intValue());
    assertEquals((long) 44, bean.getaLong().longValue());
    assertTrue(bean.getaBoolean().booleanValue());
  }

  @Test
  public void testGeneratedByteBufferSetters() {
    BeanWithByteArray bean = new BeanWithByteArray();
    List<FieldValueSetter> setters =
        JavaBeanUtils.getSetters(
            new TypeDescriptor<BeanWithByteArray>() {},
            BEAN_WITH_BYTE_ARRAY_SCHEMA,
            new SetterTypeSupplier(),
            new DefaultTypeConversionsFactory());
    setters.get(0).set(bean, "field1".getBytes(StandardCharsets.UTF_8));
    setters.get(1).set(bean, "field2".getBytes(StandardCharsets.UTF_8));

    assertArrayEquals("not equal", "field1".getBytes(StandardCharsets.UTF_8), bean.getBytes1());
    assertEquals(ByteBuffer.wrap("field2".getBytes(StandardCharsets.UTF_8)), bean.getBytes2());
  }

  private static class CustomTypeConversionsFactory extends DefaultTypeConversionsFactory {}

  public static class FluentSetterBean {
    private String name;
    private int count;
    private String[] tags;

    public String getName() {
      return name;
    }

    public FluentSetterBean setName(String name) {
      this.name = name;
      return this;
    }

    public int getCount() {
      return count;
    }

    public FluentSetterBean setCount(int count) {
      this.count = count;
      return this;
    }

    public String[] getTags() {
      return tags;
    }

    public void setTags(String[] tags) {
      this.tags = tags;
    }
  }

  static class PackagePrivateBean {
    private String value;

    public String getValue() {
      return value;
    }

    void setValue(String value) {
      this.value = value;
    }
  }

  @SuppressWarnings("unused")
  private static class PrivateBean {
    public String getValue() {
      return "";
    }

    public void setValue(String value) {}
  }

  @SuppressWarnings("ClassCanBeStatic")
  public class NonStaticInnerBean {
    public String getValue() {
      return "";
    }

    public void setValue(String value) {}
  }

  public abstract static class AbstractBean {
    public abstract String getValue();

    public abstract void setValue(String value);
  }

  public interface InterfaceBean {
    String getValue();
  }

  public static class NoDefaultCtorBean {
    public NoDefaultCtorBean(String v) {}

    public String getValue() {
      return "";
    }

    public void setValue(String value) {}
  }

  public static class PrivateCtorBean {
    private PrivateCtorBean() {}

    public String getValue() {
      return "";
    }

    public void setValue(String value) {}
  }

  public static class ProtectedCtorBean {
    protected ProtectedCtorBean() {}

    public String getValue() {
      return "";
    }

    public void setValue(String value) {}
  }

  private static class PrivateParam {}

  public static class InaccessibleSetterVariantsBean {
    @SuppressWarnings("unused")
    private void setPrivate(String v) {}

    protected void setProtected(String v) {}

    public static void setStatic(String v) {}

    public void setPrivateParam(PrivateParam p) {}

    public void setPrivateParamArray(PrivateParam[] p) {}
  }

  public static class LogicalFieldsBean {
    private LocalDate date;
    private LocalTime time;
    private LocalDateTime dateTime;
    private Instant instant;
    private UUID uuid;

    public LocalDate getDate() {
      return date;
    }

    public void setDate(LocalDate date) {
      this.date = date;
    }

    public LocalTime getTime() {
      return time;
    }

    public void setTime(LocalTime time) {
      this.time = time;
    }

    public LocalDateTime getDateTime() {
      return dateTime;
    }

    public void setDateTime(LocalDateTime dateTime) {
      this.dateTime = dateTime;
    }

    public Instant getInstant() {
      return instant;
    }

    public void setInstant(Instant instant) {
      this.instant = instant;
    }

    public UUID getUuid() {
      return uuid;
    }

    public void setUuid(UUID uuid) {
      this.uuid = uuid;
    }
  }

  public static class CacheCapBean {
    private String value;

    public String getValue() {
      return value;
    }

    public void setValue(String value) {
      this.value = value;
    }
  }

  private static FieldValueTypeSupplier fixedSupplier(List<FieldValueTypeInformation> infos) {
    return new FieldValueTypeSupplier() {
      @Override
      public List<FieldValueTypeInformation> get(TypeDescriptor<?> typeDescriptor) {
        return infos;
      }

      @Override
      public List<FieldValueTypeInformation> get(TypeDescriptor<?> typeDescriptor, Schema schema) {
        return infos;
      }
    };
  }

  @Test
  public void testGetSetterCreatorCachingFluentAndCustomFactory() throws Exception {
    Schema schema =
        Schema.builder()
            .addStringField("name")
            .addInt32Field("count")
            .addArrayField("tags", FieldType.STRING)
            .build();
    SetterTypeSupplier supplier = new SetterTypeSupplier();
    TypeDescriptor<FluentSetterBean> td = TypeDescriptor.of(FluentSetterBean.class);

    SchemaUserTypeCreator creator1 =
        JavaBeanUtils.getSetterCreator(
            td, schema, supplier, DefaultTypeConversionsFactory.INSTANCE);
    SchemaUserTypeCreator creator2 =
        JavaBeanUtils.getSetterCreator(
            td, schema, supplier, DefaultTypeConversionsFactory.INSTANCE);
    assertNotNull(creator1);
    assertSame(creator1, creator2);

    FluentSetterBean created =
        (FluentSetterBean) creator1.create("alice", 7, java.util.Arrays.asList("a", "b"));
    assertEquals("alice", created.getName());
    assertEquals(7, created.getCount());
    assertArrayEquals(new String[] {"a", "b"}, created.getTags());

    SchemaUserTypeCreator custom1 =
        JavaBeanUtils.getSetterCreator(td, schema, supplier, new CustomTypeConversionsFactory());
    SchemaUserTypeCreator custom2 =
        JavaBeanUtils.getSetterCreator(td, schema, supplier, new CustomTypeConversionsFactory());
    assertNotNull(custom1);
    assertNotNull(custom2);
    assertNotSame(custom1, custom2);

    Schema pkgSchema = Schema.builder().addStringField("value").build();
    TypeDescriptor<PackagePrivateBean> pkgTd = TypeDescriptor.of(PackagePrivateBean.class);
    FieldValueTypeSupplier pkgSupplier =
        fixedSupplier(
            Collections.singletonList(
                FieldValueTypeInformation.forSetter(
                    pkgTd, PackagePrivateBean.class.getDeclaredMethod("setValue", String.class))));
    SchemaUserTypeCreator pkgCreator =
        JavaBeanUtils.getSetterCreator(
            pkgTd, pkgSchema, pkgSupplier, DefaultTypeConversionsFactory.INSTANCE);
    assertNotNull(pkgCreator);
    PackagePrivateBean pkgBean = (PackagePrivateBean) pkgCreator.create("ok");
    assertEquals("ok", pkgBean.getValue());
  }

  @Test
  public void testGetSetterCreatorFallbackGuardsAndCacheCap() throws Exception {
    SetterTypeSupplier supplier = new SetterTypeSupplier();
    DefaultTypeConversionsFactory factory = DefaultTypeConversionsFactory.INSTANCE;
    Schema singleField = Schema.builder().addStringField("value").build();

    // > 128 fields returns null.
    Schema.Builder wideBuilder = Schema.builder();
    for (int i = 0; i < 129; i++) {
      wideBuilder.addInt32Field("f" + i);
    }
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(FluentSetterBean.class), wideBuilder.build(), supplier, factory));

    // JDK packages, abstract, interface, private, non-static inner, anonymous, local.
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(String.class), singleField, supplier, factory));
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(AbstractBean.class), singleField, supplier, factory));
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(InterfaceBean.class), singleField, supplier, factory));
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(PrivateBean.class), singleField, supplier, factory));
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(NonStaticInnerBean.class), singleField, supplier, factory));
    Object anon = new Object() {};
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(anon.getClass()), singleField, supplier, factory));
    class LocalBean {}
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(LocalBean.class), singleField, supplier, factory));

    // Constructor accessibility checks.
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(NoDefaultCtorBean.class), singleField, supplier, factory));
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(PrivateCtorBean.class), singleField, supplier, factory));
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(ProtectedCtorBean.class), singleField, supplier, factory));

    // Setter count mismatch.
    assertNull(
        JavaBeanUtils.getSetterCreator(
            TypeDescriptor.of(CacheCapBean.class),
            singleField,
            fixedSupplier(Collections.emptyList()),
            factory));

    // Setter method null / private / protected / static / private parameter / private array param.
    TypeDescriptor<InaccessibleSetterVariantsBean> variantsTd =
        TypeDescriptor.of(InaccessibleSetterVariantsBean.class);
    assertNull(
        JavaBeanUtils.getSetterCreator(
            variantsTd,
            singleField,
            fixedSupplier(
                Collections.singletonList(
                    FieldValueTypeInformation.forField(
                        TypeDescriptor.of(CacheCapBean.class),
                        CacheCapBean.class.getDeclaredField("value"),
                        0))),
            factory));
    for (java.lang.reflect.Method badMethod :
        new java.lang.reflect.Method[] {
          InaccessibleSetterVariantsBean.class.getDeclaredMethod("setPrivate", String.class),
          InaccessibleSetterVariantsBean.class.getDeclaredMethod("setProtected", String.class),
          InaccessibleSetterVariantsBean.class.getDeclaredMethod("setStatic", String.class),
          InaccessibleSetterVariantsBean.class.getDeclaredMethod(
              "setPrivateParam", PrivateParam.class),
          InaccessibleSetterVariantsBean.class.getDeclaredMethod(
              "setPrivateParamArray", PrivateParam[].class),
        }) {
      assertNull(
          badMethod.getName(),
          JavaBeanUtils.getSetterCreator(
              variantsTd,
              singleField,
              fixedSupplier(
                  Collections.singletonList(
                      FieldValueTypeInformation.forSetter(variantsTd, badMethod))),
              factory));
    }

    // Per-class cache cap (32 distinct schemas) with stateless built-in SetterTypeSupplier.
    TypeDescriptor<CacheCapBean> capTd = TypeDescriptor.of(CacheCapBean.class);
    SetterTypeSupplier builtInSupplier = new SetterTypeSupplier();
    for (int i = 0; i < 32; i++) {
      Schema distinct =
          Schema.builder()
              .addStringField("value")
              .setOptions(Schema.Options.builder().setOption("k", FieldType.INT32, i).build())
              .build();
      assertNotNull(JavaBeanUtils.getSetterCreator(capTd, distinct, builtInSupplier, factory));
    }
    Schema overflow =
        Schema.builder()
            .addStringField("value")
            .setOptions(Schema.Options.builder().setOption("k", FieldType.INT32, 99).build())
            .build();
    assertNull(JavaBeanUtils.getSetterCreator(capTd, overflow, builtInSupplier, factory));

    // Missing setter in schema (null entry from sortBySchema) returns null instead of NPE.
    Schema missingSetterSchema = Schema.builder().addStringField("nonExistentField").build();
    assertNull(
        JavaBeanUtils.getSetterCreator(capTd, missingSetterSchema, builtInSupplier, factory));

    // Stateful custom suppliers of the same class do not collide in cache.
    TypeDescriptor<TwoFieldBean> twoTd = TypeDescriptor.of(TwoFieldBean.class);
    Schema oneFieldSchema = Schema.builder().addStringField("x").build();
    SchemaUserTypeCreator creatorA =
        JavaBeanUtils.getSetterCreator(
            twoTd,
            oneFieldSchema,
            fixedSupplier(
                Collections.singletonList(
                    FieldValueTypeInformation.forSetter(
                        twoTd, TwoFieldBean.class.getMethod("setA", String.class)))),
            factory);
    SchemaUserTypeCreator creatorB =
        JavaBeanUtils.getSetterCreator(
            twoTd,
            oneFieldSchema,
            fixedSupplier(
                Collections.singletonList(
                    FieldValueTypeInformation.forSetter(
                        twoTd, TwoFieldBean.class.getMethod("setB", String.class)))),
            factory);
    assertNotNull(creatorA);
    assertNotNull(creatorB);
    TwoFieldBean resA = (TwoFieldBean) creatorA.create("va");
    TwoFieldBean resB = (TwoFieldBean) creatorB.create("vb");
    assertEquals("va", resA.getA());
    assertNull(resA.getB());
    assertNull(resB.getA());
    assertEquals("vb", resB.getB());

    // Generic bean with inaccessible private type argument and fluent setter returning private type
    // must return null instead of caching a creator that fails with IllegalAccessError.
    TypeDescriptor<GenericValueBean<PrivateParam>> genericPrivateTd =
        new TypeDescriptor<GenericValueBean<PrivateParam>>() {};
    assertNull(
        JavaBeanUtils.getSetterCreator(
            genericPrivateTd,
            Schema.builder().addStringField("value").build(),
            builtInSupplier,
            factory));
    TypeDescriptor<PrivateReturnFluentBean> privReturnTd =
        TypeDescriptor.of(PrivateReturnFluentBean.class);
    assertNull(
        JavaBeanUtils.getSetterCreator(
            privReturnTd,
            Schema.builder().addStringField("value").build(),
            builtInSupplier,
            factory));
  }

  public static class TwoFieldBean {
    private String a;
    private String b;

    public String getA() {
      return a;
    }

    public void setA(String a) {
      this.a = a;
    }

    public String getB() {
      return b;
    }

    public void setB(String b) {
      this.b = b;
    }
  }

  public static class GenericValueBean<T> {
    private T value;

    public T getValue() {
      return value;
    }

    public void setValue(T value) {
      this.value = value;
    }
  }

  public static class PrivateReturnFluentBean {
    private String value;

    public String getValue() {
      return value;
    }

    public PrivateParam setValue(String value) {
      this.value = value;
      return null;
    }
  }

  @Test
  public void testDirectLogicalTypeGetterOnJavaBean() {
    Schema schema =
        JavaBeanUtils.schemaFromJavaBeanClass(
            TypeDescriptor.of(LogicalFieldsBean.class), new GetterTypeSupplier());
    LogicalFieldsBean bean = new LogicalFieldsBean();
    bean.setDate(LocalDate.of(2026, 6, 15));
    bean.setTime(LocalTime.of(9, 15, 30));
    bean.setDateTime(LocalDateTime.of(2026, 6, 15, 9, 15, 30));
    bean.setInstant(Instant.ofEpochSecond(1_700_000_000L, 42));
    bean.setUuid(UUID.randomUUID());

    List<FieldValueGetter<LogicalFieldsBean, Object>> getters =
        JavaBeanUtils.getGetters(
            TypeDescriptor.of(LogicalFieldsBean.class),
            schema,
            new GetterTypeSupplier(),
            DefaultTypeConversionsFactory.INSTANCE);
    for (FieldValueGetter<LogicalFieldsBean, Object> getter : getters) {
      assertTrue(getter.name(), getter instanceof DirectLogicalTypeGetter);
      Object raw = getter.getRaw(bean);
      assertNotNull(getter.name(), raw);
    }
    assertNull(getters.get(0).getRaw(new LogicalFieldsBean()));

    // Non-default factory does not attach DirectLogicalTypeGetter.
    FieldValueGetter<LogicalFieldsBean, Object> customGetter =
        JavaBeanUtils.createGetter(
            new GetterTypeSupplier().get(TypeDescriptor.of(LogicalFieldsBean.class), schema).get(0),
            new CustomTypeConversionsFactory());
    assertFalse(customGetter instanceof DirectLogicalTypeGetter);
  }

  public static class ContainerSubtypesBean {
    private Set<String> strSet;
    private HashSet<String> strHashSet;
    private LinkedList<String> strLinkedList;
    private HashMap<String, Integer> strIntHashMap;
    private TreeMap<String, Integer> strIntTreeMap;
    private Set<StringBuilder> convSet;
    private HashMap<String, StringBuilder> convHashMap;

    public Set<String> getStrSet() {
      return strSet;
    }

    public void setStrSet(Set<String> strSet) {
      this.strSet = strSet;
    }

    public HashSet<String> getStrHashSet() {
      return strHashSet;
    }

    public void setStrHashSet(HashSet<String> strHashSet) {
      this.strHashSet = strHashSet;
    }

    public LinkedList<String> getStrLinkedList() {
      return strLinkedList;
    }

    public void setStrLinkedList(LinkedList<String> strLinkedList) {
      this.strLinkedList = strLinkedList;
    }

    public HashMap<String, Integer> getStrIntHashMap() {
      return strIntHashMap;
    }

    public void setStrIntHashMap(HashMap<String, Integer> strIntHashMap) {
      this.strIntHashMap = strIntHashMap;
    }

    public TreeMap<String, Integer> getStrIntTreeMap() {
      return strIntTreeMap;
    }

    public void setStrIntTreeMap(TreeMap<String, Integer> strIntTreeMap) {
      this.strIntTreeMap = strIntTreeMap;
    }

    public Set<StringBuilder> getConvSet() {
      return convSet;
    }

    public void setConvSet(Set<StringBuilder> convSet) {
      this.convSet = convSet;
    }

    public HashMap<String, StringBuilder> getConvHashMap() {
      return convHashMap;
    }

    public void setConvHashMap(HashMap<String, StringBuilder> convHashMap) {
      this.convHashMap = convHashMap;
    }
  }

  @Test
  @SuppressWarnings("JdkObsolete")
  public void testSetterCreatorWithSetAndHashMapSubtypes() {
    TypeDescriptor<ContainerSubtypesBean> td = TypeDescriptor.of(ContainerSubtypesBean.class);
    Schema schema = JavaBeanUtils.schemaFromJavaBeanClass(td, GetterTypeSupplier.INSTANCE);

    // Must generate a direct ByteBuddy setter creator without VerifyError / null fallback.
    SchemaUserTypeCreator creator =
        JavaBeanUtils.getSetterCreator(
            td, schema, new SetterTypeSupplier(), DefaultTypeConversionsFactory.INSTANCE);
    assertNotNull(creator);

    // Passing Row-style List and singletonMap inputs converts cleanly into exact subtype setters.
    List<String> listInput = Arrays.asList("a", "b");
    Object[] fromRowStyleParams = new Object[schema.getFieldCount()];
    for (int i = 0; i < schema.getFieldCount(); i++) {
      switch (schema.getField(i).getName()) {
        case "strSet":
        case "strHashSet":
        case "strLinkedList":
        case "convSet":
          fromRowStyleParams[i] = listInput;
          break;
        case "strIntHashMap":
        case "strIntTreeMap":
          fromRowStyleParams[i] = Collections.singletonMap("k", 42);
          break;
        case "convHashMap":
          fromRowStyleParams[i] = Collections.singletonMap("k", "val");
          break;
        default:
          throw new AssertionError("Unexpected field: " + schema.getField(i).getName());
      }
    }
    ContainerSubtypesBean fromRowStyle = (ContainerSubtypesBean) creator.create(fromRowStyleParams);
    assertEquals(new HashSet<>(listInput), fromRowStyle.getStrSet());
    assertEquals(new HashSet<>(listInput), fromRowStyle.getStrHashSet());
    assertEquals(new LinkedList<>(listInput), fromRowStyle.getStrLinkedList());
    assertEquals(new HashMap<>(Collections.singletonMap("k", 42)), fromRowStyle.getStrIntHashMap());
    assertEquals(new TreeMap<>(Collections.singletonMap("k", 42)), fromRowStyle.getStrIntTreeMap());
    assertEquals(2, fromRowStyle.getConvSet().size());
    assertEquals("val", fromRowStyle.getConvHashMap().get("k").toString());

    // Passing already-matching subtype instances preserves identity (zero copy).
    HashSet<String> exactSet = new HashSet<>(listInput);
    LinkedList<String> exactList = new LinkedList<>(listInput);
    HashMap<String, Integer> exactMap = new HashMap<>(Collections.singletonMap("k", 42));
    TreeMap<String, Integer> exactTreeMap = new TreeMap<>(Collections.singletonMap("k", 42));
    Object[] exactParams = new Object[schema.getFieldCount()];
    for (int i = 0; i < schema.getFieldCount(); i++) {
      switch (schema.getField(i).getName()) {
        case "strSet":
        case "strHashSet":
          exactParams[i] = exactSet;
          break;
        case "strLinkedList":
          exactParams[i] = exactList;
          break;
        case "strIntHashMap":
          exactParams[i] = exactMap;
          break;
        case "strIntTreeMap":
          exactParams[i] = exactTreeMap;
          break;
        default:
          exactParams[i] = null;
          break;
      }
    }
    ContainerSubtypesBean fromExact = (ContainerSubtypesBean) creator.create(exactParams);
    assertSame(exactSet, fromExact.getStrSet());
    assertSame(exactSet, fromExact.getStrHashSet());
    assertSame(exactList, fromExact.getStrLinkedList());
    assertSame(exactMap, fromExact.getStrIntHashMap());
    assertSame(exactTreeMap, fromExact.getStrIntTreeMap());
    assertNull(fromExact.getConvSet());
    assertNull(fromExact.getConvHashMap());

    // Also verify end-to-end JavaBeanSchema toRow -> fromRow round-trip.
    JavaBeanSchema provider = new JavaBeanSchema();
    ContainerSubtypesBean roundTripped =
        provider.fromRowFunction(td).apply(provider.toRowFunction(td).apply(fromRowStyle));
    assertEquals(fromRowStyle.getStrSet(), roundTripped.getStrSet());
    assertEquals(fromRowStyle.getStrHashSet(), roundTripped.getStrHashSet());
    assertEquals(fromRowStyle.getStrLinkedList(), roundTripped.getStrLinkedList());
    assertEquals(fromRowStyle.getStrIntHashMap(), roundTripped.getStrIntHashMap());
    assertEquals(fromRowStyle.getStrIntTreeMap(), roundTripped.getStrIntTreeMap());
    assertEquals("val", roundTripped.getConvHashMap().get("k").toString());
  }
}
