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

import static com.google.common.base.Preconditions.checkNotNull;
import static org.apache.beam.sdk.util.ByteBuddyUtils.getClassLoadingStrategy;

import com.google.common.base.Function;
import com.google.common.base.Verify;
import com.google.common.collect.Collections2;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.primitives.Primitives;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.io.Serializable;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Parameter;
import java.lang.reflect.Type;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.NamingStrategy;
import net.bytebuddy.NamingStrategy.SuffixingRandom.BaseNameResolver;
import net.bytebuddy.asm.AsmVisitorWrapper;
import net.bytebuddy.description.method.MethodDescription.ForLoadedConstructor;
import net.bytebuddy.description.method.MethodDescription.ForLoadedMethod;
import net.bytebuddy.description.modifier.FieldManifestation;
import net.bytebuddy.description.modifier.Ownership;
import net.bytebuddy.description.modifier.Visibility;
import net.bytebuddy.description.type.PackageDescription;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.description.type.TypeDescription.ForLoadedType;
import net.bytebuddy.dynamic.DynamicType;
import net.bytebuddy.dynamic.scaffold.InstrumentedType;
import net.bytebuddy.implementation.Implementation;
import net.bytebuddy.implementation.Implementation.Context;
import net.bytebuddy.implementation.bytecode.ByteCodeAppender;
import net.bytebuddy.implementation.bytecode.Duplication;
import net.bytebuddy.implementation.bytecode.StackManipulation;
import net.bytebuddy.implementation.bytecode.StackManipulation.Compound;
import net.bytebuddy.implementation.bytecode.TypeCreation;
import net.bytebuddy.implementation.bytecode.assign.Assigner;
import net.bytebuddy.implementation.bytecode.assign.Assigner.Typing;
import net.bytebuddy.implementation.bytecode.assign.TypeCasting;
import net.bytebuddy.implementation.bytecode.collection.ArrayAccess;
import net.bytebuddy.implementation.bytecode.collection.ArrayFactory;
import net.bytebuddy.implementation.bytecode.constant.ClassConstant;
import net.bytebuddy.implementation.bytecode.constant.IntegerConstant;
import net.bytebuddy.implementation.bytecode.constant.NullConstant;
import net.bytebuddy.implementation.bytecode.member.FieldAccess;
import net.bytebuddy.implementation.bytecode.member.MethodInvocation;
import net.bytebuddy.implementation.bytecode.member.MethodReturn;
import net.bytebuddy.implementation.bytecode.member.MethodVariableAccess;
import net.bytebuddy.jar.asm.ClassWriter;
import net.bytebuddy.jar.asm.Label;
import net.bytebuddy.jar.asm.MethodVisitor;
import net.bytebuddy.jar.asm.Opcodes;
import net.bytebuddy.matcher.ElementMatchers;
import net.bytebuddy.utility.RandomString;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.FieldValueGetter;
import org.apache.beam.sdk.schemas.FieldValueHaver;
import org.apache.beam.sdk.schemas.FieldValueSetter;
import org.apache.beam.sdk.schemas.FieldValueTypeInformation;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.schemas.logicaltypes.Date;
import org.apache.beam.sdk.schemas.logicaltypes.DateTime;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.schemas.logicaltypes.Time;
import org.apache.beam.sdk.schemas.logicaltypes.UuidLogicalType;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.util.common.ReflectHelpers;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.TypeParameter;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.ClassUtils;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.DateTimeZone;
import org.joda.time.Instant;
import org.joda.time.ReadableInstant;
import org.joda.time.ReadablePartial;
import org.joda.time.base.BaseLocal;

@Internal
@SuppressWarnings({
  "keyfor",
})
public class ByteBuddyUtils {
  private static final ForLoadedType ARRAYS_TYPE = new ForLoadedType(Arrays.class);
  private static final ForLoadedType ARRAY_UTILS_TYPE = new ForLoadedType(ArrayUtils.class);
  private static final ForLoadedType BYTE_ARRAY_TYPE = new ForLoadedType(byte[].class);
  private static final ForLoadedType BYTE_BUFFER_TYPE = new ForLoadedType(ByteBuffer.class);
  private static final ForLoadedType CHAR_SEQUENCE_TYPE = new ForLoadedType(CharSequence.class);
  private static final ForLoadedType INSTANT_TYPE = new ForLoadedType(Instant.class);
  private static final ForLoadedType DATE_TIME_ZONE_TYPE = new ForLoadedType(DateTimeZone.class);
  private static final ForLoadedType COLLECTION_TYPE = new ForLoadedType(Collection.class);
  private static final ForLoadedType READABLE_INSTANT_TYPE =
      new ForLoadedType(ReadableInstant.class);
  private static final ForLoadedType READABLE_PARTIAL_TYPE =
      new ForLoadedType(ReadablePartial.class);
  private static final ForLoadedType INTEGER_TYPE = new ForLoadedType(Integer.class);
  private static final ForLoadedType ENUM_TYPE = new ForLoadedType(Enum.class);
  private static final ForLoadedType BYTE_BUDDY_UTILS_TYPE =
      new ForLoadedType(ByteBuddyUtils.class);
  private static final ForLoadedType LOGICAL_TYPE_TYPE = new ForLoadedType(LogicalType.class);

  // Static LogicalType instances used by codegen for JSR-310 and UUID POJO/Bean fields. The
  // generated bytecode loads these via FieldAccess and invokes toBaseType / toInputType, so the
  // fields must be public so generated classes in user packages can access them.
  // See logicalTypeFieldName(...) for the type → field name mapping.
  public static final LogicalType<LocalDate, Long> JAVA_LOCAL_DATE_LOGICAL_TYPE = SqlTypes.DATE;
  public static final LogicalType<LocalTime, Long> JAVA_LOCAL_TIME_LOGICAL_TYPE = SqlTypes.TIME;
  public static final LogicalType<LocalDateTime, org.apache.beam.sdk.values.Row>
      JAVA_LOCAL_DATE_TIME_LOGICAL_TYPE = SqlTypes.DATETIME;
  public static final LogicalType<java.time.Instant, org.apache.beam.sdk.values.Row>
      JAVA_INSTANT_LOGICAL_TYPE = new NanosInstant();
  public static final LogicalType<UUID, org.apache.beam.sdk.values.Row> JAVA_UUID_LOGICAL_TYPE =
      SqlTypes.UUID;

  /**
   * Marker interface implemented by generated {@link FieldValueGetter}s whose {@link
   * FieldValueGetter#getRaw} directly returns an immutable JSR-310 or {@link UUID} value without
   * round-tripping through {@link LogicalType#toBaseType}.
   */
  @Internal
  public interface DirectLogicalTypeGetter {}

  /**
   * Returns the {@link Schema.LogicalType} that {@link StaticSchemaInference} infers for the given
   * Java raw type, or {@code null} if no JSR-310 / UUID inference applies.
   */
  public static @Nullable LogicalType<?, ?> inferredLogicalTypeFor(Class<?> rawType) {
    if (LocalDate.class.equals(rawType)) {
      return JAVA_LOCAL_DATE_LOGICAL_TYPE;
    } else if (LocalTime.class.equals(rawType)) {
      return JAVA_LOCAL_TIME_LOGICAL_TYPE;
    } else if (LocalDateTime.class.equals(rawType)) {
      return JAVA_LOCAL_DATE_TIME_LOGICAL_TYPE;
    } else if (java.time.Instant.class.equals(rawType)) {
      return JAVA_INSTANT_LOGICAL_TYPE;
    } else if (UUID.class.equals(rawType)) {
      return JAVA_UUID_LOGICAL_TYPE;
    }
    return null;
  }

  /**
   * Returns {@code true} when {@code logicalType} is the exact built-in logical type inferred for
   * {@code javaRawType}, enabling zero-copy pass-through without {@code toBaseType}/{@code
   * toInputType} round-trips.
   */
  public static boolean matchesInferredLogicalType(
      @Nullable LogicalType<?, ?> logicalType, Class<?> javaRawType) {
    if (logicalType == null) {
      return false;
    }
    Class<?> lc = logicalType.getClass();
    if (LocalDate.class.equals(javaRawType)) {
      return lc == Date.class;
    } else if (LocalTime.class.equals(javaRawType)) {
      return lc == Time.class;
    } else if (LocalDateTime.class.equals(javaRawType)) {
      if (lc != DateTime.class) {
        return false;
      }
      Object arg = logicalType.getArgument();
      return !(arg instanceof Integer) || (Integer) arg == 9;
    } else if (java.time.Instant.class.equals(javaRawType)) {
      return lc == NanosInstant.class;
    } else if (UUID.class.equals(javaRawType)) {
      return lc == UuidLogicalType.class;
    }
    return false;
  }

  /**
   * Accepts either a {@link LocalDate} (zero-allocation pass-through) or its {@link Long} base
   * representation, returning {@code null} for {@code null}.
   */
  public static @Nullable LocalDate toLocalDate(@Nullable Object value) {
    if (value instanceof LocalDate) {
      return (LocalDate) value;
    }
    return value == null ? null : JAVA_LOCAL_DATE_LOGICAL_TYPE.toInputType((Long) value);
  }

  /**
   * Accepts either a {@link LocalTime} (zero-allocation pass-through) or its {@link Long} base
   * representation, returning {@code null} for {@code null}.
   */
  public static @Nullable LocalTime toLocalTime(@Nullable Object value) {
    if (value instanceof LocalTime) {
      return (LocalTime) value;
    }
    return value == null ? null : JAVA_LOCAL_TIME_LOGICAL_TYPE.toInputType((Long) value);
  }

  /**
   * Accepts either a {@link LocalDateTime} (zero-allocation pass-through) or its {@link
   * org.apache.beam.sdk.values.Row} base representation, returning {@code null} for {@code null}.
   */
  public static @Nullable LocalDateTime toLocalDateTime(@Nullable Object value) {
    if (value instanceof LocalDateTime) {
      return (LocalDateTime) value;
    }
    return value == null
        ? null
        : JAVA_LOCAL_DATE_TIME_LOGICAL_TYPE.toInputType((org.apache.beam.sdk.values.Row) value);
  }

  /**
   * Accepts either a {@link java.time.Instant} (zero-allocation pass-through) or its {@link
   * org.apache.beam.sdk.values.Row} base representation, returning {@code null} for {@code null}.
   */
  public static java.time.@Nullable Instant toJavaInstant(@Nullable Object value) {
    if (value instanceof java.time.Instant) {
      return (java.time.Instant) value;
    }
    return value == null
        ? null
        : JAVA_INSTANT_LOGICAL_TYPE.toInputType((org.apache.beam.sdk.values.Row) value);
  }

  /**
   * Accepts either a {@link UUID} (zero-allocation pass-through) or its {@link
   * org.apache.beam.sdk.values.Row} base representation, returning {@code null} for {@code null}.
   */
  public static @Nullable UUID toUuid(@Nullable Object value) {
    if (value instanceof UUID) {
      return (UUID) value;
    }
    return value == null
        ? null
        : JAVA_UUID_LOGICAL_TYPE.toInputType((org.apache.beam.sdk.values.Row) value);
  }

  /** Maps a Java raw type to the typed null-safe setter helper in {@link ByteBuddyUtils}. */
  private static String logicalTypeSetterHelperName(Class<?> rawType) {
    if (LocalDate.class.equals(rawType)) {
      return "toLocalDate";
    } else if (LocalTime.class.equals(rawType)) {
      return "toLocalTime";
    } else if (LocalDateTime.class.equals(rawType)) {
      return "toLocalDateTime";
    } else if (java.time.Instant.class.equals(rawType)) {
      return "toJavaInstant";
    } else if (UUID.class.equals(rawType)) {
      return "toUuid";
    }
    throw new IllegalArgumentException("Not an inferred logical type: " + rawType);
  }

  /** Maps a Java raw type to the static field name in {@link ByteBuddyUtils} that holds it. */
  private static String logicalTypeFieldName(Class<?> rawType) {
    if (LocalDate.class.equals(rawType)) {
      return "JAVA_LOCAL_DATE_LOGICAL_TYPE";
    } else if (LocalTime.class.equals(rawType)) {
      return "JAVA_LOCAL_TIME_LOGICAL_TYPE";
    } else if (LocalDateTime.class.equals(rawType)) {
      return "JAVA_LOCAL_DATE_TIME_LOGICAL_TYPE";
    } else if (java.time.Instant.class.equals(rawType)) {
      return "JAVA_INSTANT_LOGICAL_TYPE";
    } else if (UUID.class.equals(rawType)) {
      return "JAVA_UUID_LOGICAL_TYPE";
    }
    throw new IllegalArgumentException("Not an inferred logical type: " + rawType);
  }

  /** Stack manipulation that pushes the static {@link LogicalType} for the given Java type. */
  private static StackManipulation loadLogicalType(Class<?> rawType) {
    return FieldAccess.forField(
            BYTE_BUDDY_UTILS_TYPE
                .getDeclaredFields()
                .filter(ElementMatchers.named(logicalTypeFieldName(rawType)))
                .getOnly())
        .read();
  }

  /**
   * A naming strategy for ByteBuddy classes.
   *
   * <p>We always inject the generator classes in the same same package as the user's target class.
   * This way, if the class fields or methods are package private, our generated class can still
   * access them.
   */
  public static class InjectPackageStrategy extends NamingStrategy.AbstractBase {
    /** A resolver for the base name for naming the unnamed type. */
    private static final BaseNameResolver baseNameResolver =
        BaseNameResolver.ForUnnamedType.INSTANCE;

    private static final String SUFFIX = "SchemaCodeGen";

    private final RandomString randomString;

    private final @Nullable String targetPackage;

    public InjectPackageStrategy(Class<?> baseType) {
      randomString = new RandomString();
      this.targetPackage = baseType.getPackage() != null ? baseType.getPackage().getName() : null;
    }

    @Override
    protected String name(TypeDescription superClass) {
      String baseName = baseNameResolver.resolve(superClass);
      int lastDot = baseName.lastIndexOf('.');
      String className = baseName.substring(lastDot, baseName.length());
      // If the target class is in a prohibited package (java.*) then leave the original package
      // alone.
      String realPackage =
          overridePackage(targetPackage)
              ? targetPackage
              : Optional.ofNullable(superClass.getPackage())
                  .map(PackageDescription::getName)
                  .orElse("");
      return realPackage + className + "$" + SUFFIX + "$" + randomString.nextString();
    }

    private static boolean overridePackage(@Nullable String targetPackage) {
      return targetPackage != null && !targetPackage.startsWith("java.");
    }
  }
  ;

  static class IfNullElse implements StackManipulation {
    private final StackManipulation readValue;
    private final StackManipulation onNull;
    private final StackManipulation onNotNull;

    IfNullElse(StackManipulation readValue, StackManipulation onNull, StackManipulation onNotNull) {
      this.readValue = readValue;
      this.onNull = onNull;
      this.onNotNull = onNotNull;
    }

    @Override
    public boolean isValid() {
      return true;
    }

    @Override
    public StackManipulation.Size apply(MethodVisitor methodVisitor, Context context) {
      StackManipulation.Size size = new StackManipulation.Size(0, 0);
      size = size.aggregate(readValue.apply(methodVisitor, context));
      Label label = new Label();
      Label skipLabel = new Label();
      methodVisitor.visitJumpInsn(Opcodes.IFNONNULL, label);
      size = size.aggregate(new StackManipulation.Size(-1, 0));
      size = size.aggregate(onNull.apply(methodVisitor, context));
      methodVisitor.visitJumpInsn(Opcodes.GOTO, skipLabel);
      size = size.aggregate(new StackManipulation.Size(0, 1));
      methodVisitor.visitLabel(label);
      // We set COMPUTE_FRAMES on our builders, which causes ASM to calculate the correct frame
      // information to insert here.
      size = size.aggregate(onNotNull.apply(methodVisitor, context));
      methodVisitor.visitLabel(skipLabel);
      return size;
    }
  }

  // This StackManipulation returns onNotNull if the result of readValue is not null. Otherwise it
  // returns null.
  static class ShortCircuitReturnNull extends IfNullElse {
    ShortCircuitReturnNull(StackManipulation readValue, StackManipulation onNotNull) {
      super(readValue, NullConstant.INSTANCE, onNotNull);
    }
  }

  // Create a new FieldValueGetter subclass.
  @SuppressWarnings("unchecked")
  public static <ObjectT, ValueT>
      DynamicType.Builder<FieldValueGetter<@NonNull ObjectT, ValueT>> subclassGetterInterface(
          ByteBuddy byteBuddy, Type objectType, Type fieldType) {
    TypeDescription.Generic getterGenericType =
        TypeDescription.Generic.Builder.parameterizedType(
                FieldValueGetter.class, objectType, fieldType)
            .build();
    return (DynamicType.Builder<FieldValueGetter<@NonNull ObjectT, ValueT>>)
        byteBuddy.with(new InjectPackageStrategy((Class) objectType)).subclass(getterGenericType);
  }

  // Create a new FieldValueSetter subclass.
  @SuppressWarnings("unchecked")
  public static <ObjectT, ValueT>
      DynamicType.Builder<FieldValueSetter<ObjectT, ValueT>> subclassSetterInterface(
          ByteBuddy byteBuddy, Type objectType, Type fieldType) {
    TypeDescription.Generic setterGenericType =
        TypeDescription.Generic.Builder.parameterizedType(
                FieldValueSetter.class, objectType, fieldType)
            .build();
    return (DynamicType.Builder)
        byteBuddy.with(new InjectPackageStrategy((Class) objectType)).subclass(setterGenericType);
  }

  @SuppressWarnings("unchecked")
  public static <ObjectT> DynamicType.Builder<FieldValueHaver<ObjectT>> subclassHaverInterface(
      ByteBuddy byteBuddy, Class<?> objectType) {
    TypeDescription.Generic haverGenericType =
        TypeDescription.Generic.Builder.parameterizedType(FieldValueHaver.class, objectType)
            .build();
    return (DynamicType.Builder<FieldValueHaver<ObjectT>>)
        byteBuddy.with(new InjectPackageStrategy(objectType)).subclass(haverGenericType);
  }

  public interface TypeConversionsFactory {
    TypeConversion<Type> createTypeConversion(boolean returnRawTypes);

    TypeConversion<StackManipulation> createGetterConversions(StackManipulation readValue);

    TypeConversion<StackManipulation> createSetterConversions(StackManipulation readValue);
  }

  /** Unique probe sentinel used to detect whether a {@link TypeConversion} is an identity. */
  static final StackManipulation IDENTITY_PROBE =
      new StackManipulation() {
        @Override
        public boolean isValid() {
          return true;
        }

        @Override
        public Size apply(MethodVisitor methodVisitor, Context context) {
          throw new UnsupportedOperationException("IDENTITY_PROBE must never be emitted");
        }
      };

  /**
   * Cached Guava identity function used for map key/value pairs where one side needs no conversion.
   */
  public static final Function<Object, Object> IDENTITY_FUNCTION = input -> input;

  private static final ClassValue<Object @Nullable []> ENUM_CONSTANTS_CACHE =
      new ClassValue<Object @Nullable []>() {
        @Override
        protected Object @Nullable [] computeValue(Class<?> type) {
          return type.getEnumConstants();
        }
      };

  /** Returns the enum constant at {@code ordinal} without cloning {@code $VALUES}. */
  public static Object enumConstantForOrdinal(Class<?> enumClass, int ordinal) {
    Object[] constants = Preconditions.checkStateNotNull(ENUM_CONSTANTS_CACHE.get(enumClass));
    if (ordinal < 0 || ordinal >= constants.length) {
      throw new IllegalArgumentException(
          "Unknown enum ordinal " + ordinal + " for " + enumClass.getName());
    }
    return constants[ordinal];
  }

  /**
   * Returns {@code iterable} as a materialized {@link ArrayList} without copying if it already is
   * one, returning {@code null} for {@code null}. Lazy views (e.g. {@link Lists#transform}) and
   * fixed-size {@link Arrays#asList} wrappers are copied into a mutable {@link ArrayList}.
   */
  public static <T> @Nullable ArrayList<T> ensureArrayList(@Nullable Iterable<T> iterable) {
    if (iterable instanceof ArrayList) {
      return (ArrayList<T>) iterable;
    }
    return iterable == null ? null : Lists.newArrayList(iterable);
  }

  /**
   * Returns {@code iterable} as a {@link LinkedList} without copying if it already is one,
   * returning {@code null} for {@code null}.
   */
  public static <T> @Nullable LinkedList<T> ensureLinkedList(@Nullable Iterable<T> iterable) {
    if (iterable instanceof LinkedList) {
      return (LinkedList<T>) iterable;
    }
    return iterable == null ? null : Lists.newLinkedList(iterable);
  }

  /**
   * Returns {@code iterable} as a {@link Set} without copying if it already is one, returning
   * {@code null} for {@code null}.
   */
  public static <T> @Nullable Set<T> ensureSet(@Nullable Iterable<T> iterable) {
    if (iterable instanceof Set) {
      return (Set<T>) iterable;
    }
    return iterable == null ? null : Sets.newHashSet(iterable);
  }

  /**
   * Returns {@code iterable} as a {@link HashSet} without copying if it already is one, returning
   * {@code null} for {@code null}.
   */
  public static <T> @Nullable HashSet<T> ensureHashSet(@Nullable Iterable<T> iterable) {
    if (iterable instanceof HashSet) {
      return (HashSet<T>) iterable;
    }
    return iterable == null ? null : Sets.newHashSet(iterable);
  }

  /**
   * Returns {@code iterable} as a {@link LinkedHashSet} without copying if it already is one,
   * returning {@code null} for {@code null}.
   */
  public static <T> @Nullable LinkedHashSet<T> ensureLinkedHashSet(@Nullable Iterable<T> iterable) {
    if (iterable instanceof LinkedHashSet) {
      return (LinkedHashSet<T>) iterable;
    }
    return iterable == null ? null : Sets.newLinkedHashSet(iterable);
  }

  /**
   * Returns {@code iterable} as a {@link SortedSet} without copying if it already is one, returning
   * {@code null} for {@code null}.
   */
  public static <T> @Nullable SortedSet<T> ensureSortedSet(@Nullable Iterable<T> iterable) {
    if (iterable instanceof SortedSet) {
      return (SortedSet<T>) iterable;
    }
    return ensureTreeSet(iterable);
  }

  /**
   * Returns {@code iterable} as a {@link TreeSet} without copying if it already is one (preserving
   * custom comparators for {@link SortedSet} inputs), returning {@code null} for {@code null}.
   */
  public static <T> @Nullable TreeSet<T> ensureTreeSet(@Nullable Iterable<T> iterable) {
    if (iterable instanceof TreeSet) {
      return (TreeSet<T>) iterable;
    }
    if (iterable == null) {
      return null;
    }
    if (iterable instanceof SortedSet) {
      return new TreeSet<>((SortedSet<T>) iterable);
    }
    TreeSet<T> result = new TreeSet<>();
    Iterables.addAll(result, iterable);
    return result;
  }

  /**
   * Returns {@code map} as a {@link HashMap} without copying if it already is one, returning {@code
   * null} for {@code null}.
   */
  @SuppressWarnings("unchecked")
  public static <K, V> @Nullable HashMap<K, V> ensureHashMap(@Nullable Map<K, V> map) {
    if (map instanceof HashMap) {
      return (HashMap<K, V>) map;
    }
    if (map == null) {
      return null;
    }
    if (map instanceof TransformingMap
        && ((TransformingMap<?, ?, ?, ?>) map).delegateMap instanceof HashMap) {
      return (HashMap<K, V>) ((TransformingMap<?, ?, ?, ?>) map).delegateMap;
    }
    return new HashMap<>(map);
  }

  /**
   * Returns {@code map} as a {@link LinkedHashMap} without copying if it already is one, returning
   * {@code null} for {@code null}.
   */
  @SuppressWarnings("unchecked")
  public static <K, V> @Nullable LinkedHashMap<K, V> ensureLinkedHashMap(@Nullable Map<K, V> map) {
    if (map instanceof LinkedHashMap) {
      return (LinkedHashMap<K, V>) map;
    }
    if (map == null) {
      return null;
    }
    if (map instanceof TransformingMap
        && ((TransformingMap<?, ?, ?, ?>) map).delegateMap instanceof LinkedHashMap) {
      return (LinkedHashMap<K, V>) ((TransformingMap<?, ?, ?, ?>) map).delegateMap;
    }
    return new LinkedHashMap<>(map);
  }

  /**
   * Returns {@code map} as a {@link SortedMap} without copying if it already is one, returning
   * {@code null} for {@code null}.
   */
  public static <K, V> @Nullable SortedMap<K, V> ensureSortedMap(@Nullable Map<K, V> map) {
    if (map instanceof SortedMap) {
      return (SortedMap<K, V>) map;
    }
    return ensureTreeMap(map);
  }

  /**
   * Returns {@code map} as a {@link TreeMap} without copying if it already is one (preserving
   * custom comparators for {@link SortedMap} inputs), returning {@code null} for {@code null}.
   */
  @SuppressWarnings("unchecked")
  public static <K, V> @Nullable TreeMap<K, V> ensureTreeMap(@Nullable Map<K, V> map) {
    if (map instanceof TreeMap) {
      return (TreeMap<K, V>) map;
    }
    if (map == null) {
      return null;
    }
    if (map instanceof TransformingMap
        && ((TransformingMap<?, ?, ?, ?>) map).delegateMap instanceof TreeMap) {
      return (TreeMap<K, V>) ((TransformingMap<?, ?, ?, ?>) map).delegateMap;
    }
    if (map instanceof SortedMap) {
      return new TreeMap<>((SortedMap<K, ? extends V>) map);
    }
    return new TreeMap<>(map);
  }

  /**
   * Returns {@code map} as a {@link ConcurrentHashMap} without copying if it already is one,
   * returning {@code null} for {@code null}.
   */
  public static <K extends @NonNull Object, V extends @NonNull Object> @Nullable
      ConcurrentHashMap<K, V> ensureConcurrentHashMap(@Nullable Map<K, V> map) {
    if (map instanceof ConcurrentHashMap) {
      return (ConcurrentHashMap<K, V>) map;
    }
    return map == null ? null : new ConcurrentHashMap<>(map);
  }

  /** Eagerly transforms {@code iterable} into a pre-sized {@link ArrayList} in a single pass. */
  public static <FromT, DestT> @Nullable ArrayList<DestT> transformToArrayList(
      @Nullable Iterable<FromT> iterable, Function<FromT, DestT> function) {
    if (iterable == null) {
      return null;
    }
    if (iterable instanceof Collection) {
      Collection<FromT> col = (Collection<FromT>) iterable;
      ArrayList<DestT> result = new ArrayList<>(col.size());
      if (col instanceof List && col instanceof java.util.RandomAccess) {
        List<FromT> list = (List<FromT>) col;
        for (int i = 0, n = list.size(); i < n; i++) {
          result.add(function.apply(list.get(i)));
        }
      } else {
        for (FromT item : col) {
          result.add(function.apply(item));
        }
      }
      return result;
    }
    ArrayList<DestT> result = new ArrayList<>();
    for (FromT item : iterable) {
      result.add(function.apply(item));
    }
    return result;
  }

  static boolean isIdentityConversion(
      java.util.function.Function<StackManipulation, StackManipulation> convert) {
    return convert.apply(IDENTITY_PROBE) == IDENTITY_PROBE;
  }

  public static class DefaultTypeConversionsFactory implements TypeConversionsFactory {
    public static final DefaultTypeConversionsFactory INSTANCE =
        new DefaultTypeConversionsFactory();

    @Override
    public TypeConversion<Type> createTypeConversion(boolean returnRawTypes) {
      return new ConvertType(returnRawTypes);
    }

    @Override
    public TypeConversion<StackManipulation> createGetterConversions(StackManipulation readValue) {
      return new ConvertValueForGetter(readValue);
    }

    @Override
    public TypeConversion<StackManipulation> createSetterConversions(StackManipulation readValue) {
      return new ConvertValueForSetter(readValue);
    }
  }

  // Base class used below to convert types.
  @SuppressWarnings("unchecked")
  public abstract static class TypeConversion<T> {
    public T convert(TypeDescriptor<?> typeDescriptor) {
      if (typeDescriptor.isArray()
          && !Preconditions.checkArgumentNotNull(typeDescriptor.getComponentType())
              .getRawType()
              .equals(byte.class)) {
        // Byte arrays are special, so leave those alone.
        return convertArray(typeDescriptor);
      } else if (typeDescriptor.isSubtypeOf(TypeDescriptor.of(Map.class))) {
        return convertMap(typeDescriptor);
      } else if (typeDescriptor.isSubtypeOf(TypeDescriptor.of(ReadableInstant.class))) {
        return convertDateTime(typeDescriptor);
      } else if (typeDescriptor.isSubtypeOf(TypeDescriptor.of(ReadablePartial.class))) {
        return convertDateTime(typeDescriptor);
      } else if (inferredLogicalTypeFor(typeDescriptor.getRawType()) != null) {
        return convertLogicalType(typeDescriptor);
      } else if (typeDescriptor.isSubtypeOf(TypeDescriptor.of(ByteBuffer.class))) {
        return convertByteBuffer(typeDescriptor);
      } else if (typeDescriptor.isSubtypeOf(TypeDescriptor.of(CharSequence.class))) {
        return convertCharSequence(typeDescriptor);
      } else if (typeDescriptor.getRawType().isPrimitive()) {
        return convertPrimitive(typeDescriptor);
      } else if (typeDescriptor.getRawType().isEnum()) {
        return convertEnum(typeDescriptor);
      } else if (typeDescriptor.isSubtypeOf(TypeDescriptor.of(Iterable.class))) {
        if (typeDescriptor.isSubtypeOf(TypeDescriptor.of(List.class))) {
          return convertList(typeDescriptor);
        } else if (typeDescriptor.isSubtypeOf(TypeDescriptor.of(Collection.class))) {
          return convertCollection(typeDescriptor);
        } else {
          return convertIterable(typeDescriptor);
        }
      } else {
        return convertDefault(typeDescriptor);
      }
    }

    protected StackManipulation shortCircuitReturnNull(
        StackManipulation readValue, StackManipulation onNotNull) {
      return new ShortCircuitReturnNull(readValue, onNotNull);
    }

    protected abstract T convertArray(TypeDescriptor<?> type);

    protected abstract T convertIterable(TypeDescriptor<?> type);

    protected abstract T convertCollection(TypeDescriptor<?> type);

    protected abstract T convertList(TypeDescriptor<?> type);

    protected abstract T convertMap(TypeDescriptor<?> type);

    protected abstract T convertDateTime(TypeDescriptor<?> type);

    /**
     * Handles JSR-310 ({@link LocalDate}, {@link LocalTime}, {@link LocalDateTime}, {@link
     * java.time.Instant}) and {@link UUID} fields, which {@link StaticSchemaInference} infers as
     * Beam {@link LogicalType}s. Subclasses emit code that round-trips through the corresponding
     * static {@link LogicalType} instance ({@link #JAVA_LOCAL_DATE_LOGICAL_TYPE} etc.).
     */
    protected abstract T convertLogicalType(TypeDescriptor<?> type);

    protected abstract T convertByteBuffer(TypeDescriptor<?> type);

    protected abstract T convertCharSequence(TypeDescriptor<?> type);

    protected abstract T convertPrimitive(TypeDescriptor<?> type);

    protected abstract T convertEnum(TypeDescriptor<?> type);

    protected abstract T convertDefault(TypeDescriptor<?> type);
  }

  /**
   * Give a Java type, returns the Java type expected for use with Row. For example, both {@link
   * StringBuffer} and {@link String} are represented as a {@link String} in Row. This determines
   * what the return type of the getter will be. For instance, the following POJO class:
   *
   * <pre><code>
   * class POJO {
   *   StringBuffer str;
   *   int[] array;
   * }
   * </code></pre>
   *
   * Generates the following getters:
   *
   * <pre><code>{@literal FieldValueGetter<POJO, String>}</code></pre>
   *
   * <pre><code>{@literal FieldValueGetter<POJO, List<Integer>>}</code></pre>
   */
  public static class ConvertType extends TypeConversion<Type> {
    private boolean returnRawTypes;

    protected ConvertType(boolean returnRawTypes) {
      this.returnRawTypes = returnRawTypes;
    }

    @Override
    protected Type convertArray(TypeDescriptor<?> type) {
      TypeDescriptor<?> ret =
          createCollectionType(Preconditions.checkArgumentNotNull(type.getComponentType()));
      return returnRawTypes ? ret.getRawType() : ret.getType();
    }

    @Override
    protected Type convertCollection(TypeDescriptor<?> type) {
      TypeDescriptor<?> ret =
          createCollectionType(
              Preconditions.checkArgumentNotNull(ReflectUtils.getIterableComponentType(type)));
      return returnRawTypes ? ret.getRawType() : ret.getType();
    }

    @Override
    protected Type convertList(TypeDescriptor<?> type) {
      TypeDescriptor<?> ret =
          createCollectionType(
              Preconditions.checkArgumentNotNull(ReflectUtils.getIterableComponentType(type)));
      return returnRawTypes ? ret.getRawType() : ret.getType();
    }

    @Override
    protected Type convertIterable(TypeDescriptor<?> type) {
      TypeDescriptor<?> ret =
          createIterableType(
              Preconditions.checkArgumentNotNull(ReflectUtils.getIterableComponentType(type)));
      return returnRawTypes ? ret.getRawType() : ret.getType();
    }

    @Override
    protected Type convertMap(TypeDescriptor<?> type) {
      return Map.class;
    }

    @Override
    protected Type convertDateTime(TypeDescriptor<?> type) {
      return Instant.class;
    }

    @Override
    protected Type convertLogicalType(TypeDescriptor<?> type) {
      // The codegen-generated getter returns the LogicalType's base value (Long for
      // Date/Time, Row for DateTime/NanosInstant/UUID). Object.class is a safe upper bound
      // for the FieldValueGetter signature; the framework's GetLogicalInputType wrapper
      // converts back to the input type before exposing the value to user code.
      return Object.class;
    }

    @Override
    protected Type convertByteBuffer(TypeDescriptor<?> type) {
      return byte[].class;
    }

    @Override
    protected Type convertCharSequence(TypeDescriptor<?> type) {
      return String.class;
    }

    @Override
    protected Type convertPrimitive(TypeDescriptor<?> type) {
      return ClassUtils.primitiveToWrapper(type.getRawType());
    }

    @Override
    protected Type convertEnum(TypeDescriptor<?> type) {
      return Integer.class;
    }

    @Override
    protected Type convertDefault(TypeDescriptor<?> type) {
      return returnRawTypes ? type.getRawType() : type.getType();
    }

    public static TypeDescriptor<?> primitiveToWrapper(TypeDescriptor<?> typeDescriptor) {
      Class<?> cls = typeDescriptor.getRawType();
      if (cls.isPrimitive()) {
        return TypeDescriptor.of(ClassUtils.primitiveToWrapper(cls));
      } else {
        return typeDescriptor;
      }
    }

    @SuppressWarnings("unchecked")
    private <ElementT> TypeDescriptor<Collection<ElementT>> createCollectionType(
        TypeDescriptor<?> componentType) {
      TypeDescriptor<ElementT> wrappedComponentType =
          (TypeDescriptor<ElementT>) primitiveToWrapper(componentType);
      return new TypeDescriptor<Collection<ElementT>>() {}.where(
          new TypeParameter<ElementT>() {}, wrappedComponentType);
    }

    @SuppressWarnings("unchecked")
    private <ElementT> TypeDescriptor<Iterable<ElementT>> createIterableType(
        TypeDescriptor<?> componentType) {
      TypeDescriptor<ElementT> wrappedComponentType =
          (TypeDescriptor<ElementT>) primitiveToWrapper(componentType);
      return new TypeDescriptor<Iterable<ElementT>>() {}.where(
          new TypeParameter<ElementT>() {}, wrappedComponentType);
    }
  }

  private static final ByteBuddy BYTE_BUDDY = new ByteBuddy();

  private static final String FUNCTION_INSTANCE_FIELD = "INSTANCE";

  private static Class<?> unwrapArrayComponent(Class<?> clazz) {
    while (clazz.isArray()) {
      clazz = Preconditions.checkStateNotNull(clazz.getComponentType());
    }
    return clazz;
  }

  // When processing a container (e.g. List<T>) we need to recursively process the element type.
  // This function generates a subclass of Function that can be used to recursively transform each
  // element of the container, exposing a public static INSTANCE field to avoid per-element
  // allocations.
  static Class<?> createCollectionTransformFunction(
      Type fromType, Type toType, Function<StackManipulation, StackManipulation> convertElement) {
    Class<?> anchorType = unwrapArrayComponent((Class<?>) fromType);
    if (anchorType.getClassLoader() == null && toType instanceof Class) {
      Class<?> candidate = unwrapArrayComponent((Class<?>) toType);
      if (candidate.getClassLoader() != null) {
        anchorType = candidate;
      }
    }
    // Generate a TypeDescription for the class we want to generate.
    TypeDescription.Generic functionGenericType =
        TypeDescription.Generic.Builder.parameterizedType(
                Function.class, Primitives.wrap((Class) fromType), Primitives.wrap((Class) toType))
            .build();

    DynamicType.Builder<Function<?, ?>> builder =
        (DynamicType.Builder)
            BYTE_BUDDY
                .with(new InjectPackageStrategy(anchorType))
                .subclass(functionGenericType)
                .defineField(
                    FUNCTION_INSTANCE_FIELD,
                    Function.class,
                    Visibility.PUBLIC,
                    Ownership.STATIC,
                    FieldManifestation.FINAL)
                .initializer(
                    (methodVisitor, implementationContext, instrumentedMethod) -> {
                      TypeDescription instrumentedType =
                          implementationContext.getInstrumentedType();
                      StackManipulation init =
                          new StackManipulation.Compound(
                              TypeCreation.of(instrumentedType),
                              Duplication.SINGLE,
                              MethodInvocation.invoke(
                                  instrumentedType
                                      .getDeclaredMethods()
                                      .filter(ElementMatchers.isDefaultConstructor())
                                      .getOnly()),
                              FieldAccess.forField(
                                      instrumentedType
                                          .getDeclaredFields()
                                          .filter(ElementMatchers.named(FUNCTION_INSTANCE_FIELD))
                                          .getOnly())
                                  .write());
                      StackManipulation.Size size =
                          init.apply(methodVisitor, implementationContext);
                      return new ByteCodeAppender.Size(size.getMaximalSize(), 0);
                    })
                .method(ElementMatchers.named("apply"))
                .intercept(
                    new Implementation() {
                      @Override
                      public ByteCodeAppender appender(Target target) {
                        return (methodVisitor, implementationContext, instrumentedMethod) -> {
                          // this + method parameters.
                          int numLocals = 1 + instrumentedMethod.getParameters().size();

                          StackManipulation readValue = MethodVariableAccess.REFERENCE.loadFrom(1);
                          StackManipulation stackManipulation =
                              new StackManipulation.Compound(
                                  convertElement.apply(readValue), MethodReturn.REFERENCE);

                          StackManipulation.Size size =
                              stackManipulation.apply(methodVisitor, implementationContext);
                          return new ByteCodeAppender.Size(size.getMaximalSize(), numLocals);
                        };
                      }

                      @Override
                      public InstrumentedType prepare(InstrumentedType instrumentedType) {
                        return instrumentedType;
                      }
                    });

    return builder
        .visit(new AsmVisitorWrapper.ForDeclaredMethods().writerFlags(ClassWriter.COMPUTE_FRAMES))
        .make()
        .load(
            ReflectHelpers.findClassLoader(anchorType.getClassLoader()),
            getClassLoadingStrategy(
                anchorType.getClassLoader() == null ? Function.class : anchorType))
        .getLoaded();
  }

  private static StackManipulation loadFunctionInstance(ForLoadedType functionType) {
    return FieldAccess.forField(
            functionType
                .getDeclaredFields()
                .filter(ElementMatchers.named(FUNCTION_INSTANCE_FIELD))
                .getOnly())
        .read();
  }

  private static StackManipulation loadIdentityFunction() {
    return FieldAccess.forField(
            BYTE_BUDDY_UTILS_TYPE
                .getDeclaredFields()
                .filter(ElementMatchers.named("IDENTITY_FUNCTION"))
                .getOnly())
        .read();
  }

  // A function to transform a container, special casing List and Collection types. This is used in
  // byte-buddy generated code.
  public static <FromT, DestT> Iterable<DestT> transformContainer(
      Iterable<FromT> iterable, Function<FromT, DestT> function) {
    if (iterable instanceof List) {
      return Lists.transform((List<FromT>) iterable, function);
    } else if (iterable instanceof Collection) {
      return Collections2.transform((Collection<FromT>) iterable, function);
    } else {
      return Iterables.transform(iterable, function);
    }
  }

  static StackManipulation createTransformingContainer(
      ForLoadedType functionType, StackManipulation readValue) {
    return new Compound(
        readValue,
        loadFunctionInstance(functionType),
        MethodInvocation.invoke(
            BYTE_BUDDY_UTILS_TYPE
                .getDeclaredMethods()
                .filter(ElementMatchers.named("transformContainer"))
                .getOnly()));
  }

  public static <K1, V1, K2, V2> TransformingMap<K1, V1, K2, V2> getTransformingMap(
      Map<K1, V1> sourceMap, Function<K1, K2> keyFunction, Function<V1, V2> valueFunction) {
    return new TransformingMap<>(sourceMap, keyFunction, valueFunction);
  }

  public static class TransformingMap<K1, V1, K2, V2> implements Map<K2, V2>, Serializable {
    private final Map<K2, V2> delegateMap;

    @SuppressWarnings("unchecked")
    public TransformingMap(
        Map<K1, V1> sourceMap, Function<K1, K2> keyFunction, Function<V1, V2> valueFunction) {
      if (sourceMap instanceof SortedMap) {
        delegateMap =
            (Map<K2, V2>)
                Maps.newTreeMap(); // We don't support copying the comparator. Makes no sense if key
        // is changing.
      } else if (sourceMap instanceof LinkedHashMap) {
        delegateMap = Maps.newLinkedHashMapWithExpectedSize(sourceMap.size());
      } else {
        delegateMap = Maps.newHashMapWithExpectedSize(sourceMap.size());
      }
      boolean convertKey = keyFunction != IDENTITY_FUNCTION;
      boolean convertValue = valueFunction != IDENTITY_FUNCTION;
      for (Map.Entry<K1, V1> entry : sourceMap.entrySet()) {
        K2 k = convertKey ? keyFunction.apply(entry.getKey()) : (K2) entry.getKey();
        V2 v = convertValue ? valueFunction.apply(entry.getValue()) : (V2) entry.getValue();
        delegateMap.put(k, v);
      }
    }

    @Override
    public int size() {
      return delegateMap.size();
    }

    @Override
    public boolean isEmpty() {
      return delegateMap.isEmpty();
    }

    @Override
    public boolean containsKey(Object key) {
      return delegateMap.containsKey(key);
    }

    @Override
    public boolean containsValue(Object value) {
      return delegateMap.containsValue(value);
    }

    @Override
    public @Nullable V2 get(Object key) {
      return delegateMap.get(key);
    }

    @Override
    public @Nullable V2 put(K2 key, V2 value) {
      return delegateMap.put(key, value);
    }

    @Override
    public @Nullable V2 remove(Object key) {
      return delegateMap.remove(key);
    }

    @Override
    public void putAll(Map<? extends K2, ? extends V2> m) {
      delegateMap.putAll(m);
    }

    @Override
    public void clear() {
      delegateMap.clear();
      ;
    }

    @Override
    public Set<K2> keySet() {
      return delegateMap.keySet();
    }

    @Override
    public Collection<V2> values() {
      return delegateMap.values();
    }

    @Override
    public Set<Entry<K2, V2>> entrySet() {
      return delegateMap.entrySet();
    }

    @Override
    public boolean equals(@Nullable Object o) {
      if (this == o) {
        return true;
      }
      if (o instanceof TransformingMap) {
        return Objects.equals(delegateMap, ((TransformingMap<?, ?, ?, ?>) o).delegateMap);
      }
      if (o instanceof Map) {
        return delegateMap.equals(o);
      }
      return false;
    }

    @Override
    public int hashCode() {
      return delegateMap.hashCode();
    }

    @Override
    public String toString() {
      return delegateMap.toString();
    }
  }

  /**
   * Takes a {@link StackManipulation} that returns a value. Prepares this value to be returned by a
   * getter. {@link org.apache.beam.sdk.values.Row} needs getters to return specific types, but we
   * allow user objects to contain different but equivalent types. Therefore we must convert some of
   * these types before returning. These conversions correspond to the ones defined in {@link
   * ConvertType}. This class generates the code to do these conversion.
   */
  public static class ConvertValueForGetter extends TypeConversion<StackManipulation> {
    // The code that reads the value.
    protected final StackManipulation readValue;

    protected ConvertValueForGetter(StackManipulation readValue) {
      this.readValue = readValue;
    }

    protected TypeConversionsFactory getFactory() {
      return DefaultTypeConversionsFactory.INSTANCE;
    }

    @Override
    protected StackManipulation convertArray(TypeDescriptor<?> type) {
      if (readValue == IDENTITY_PROBE) {
        return StackManipulation.Illegal.INSTANCE;
      }
      // Generate the following code:
      // return isComponentTypePrimitive ? Arrays.asList(ArrayUtils.toObject(value))
      //     : Arrays.asList(value);

      TypeDescriptor<?> componentType = Preconditions.checkArgumentNotNull(type.getComponentType());
      ForLoadedType loadedArrayType = new ForLoadedType(type.getRawType());
      StackManipulation readArrayValue = readValue;
      // Row always expects to get an Iterable back for array types. Wrap this array into a
      // List using Arrays.asList before returning.
      if (Preconditions.checkArgumentNotNull(loadedArrayType.getComponentType()).isPrimitive()) {
        // Arrays.asList doesn't take primitive arrays, so convert first using ArrayUtils.toObject.
        readArrayValue =
            new Compound(
                readArrayValue,
                MethodInvocation.invoke(
                    ARRAY_UTILS_TYPE
                        .getDeclaredMethods()
                        .filter(
                            ElementMatchers.isStatic()
                                .and(ElementMatchers.named("toObject"))
                                .and(ElementMatchers.takesArguments(loadedArrayType)))
                        .getOnly()));

        componentType = TypeDescriptor.of(Primitives.wrap(componentType.getRawType()));
      }
      // Now convert to a List object.
      StackManipulation readListValue =
          new Compound(
              readArrayValue,
              MethodInvocation.invoke(
                  ARRAYS_TYPE
                      .getDeclaredMethods()
                      .filter(ElementMatchers.isStatic().and(ElementMatchers.named("asList")))
                      .getOnly()));

      // Generate a Function to convert the element-type objects only when conversion is
      // non-identity.
      StackManipulation stackManipulation;
      final TypeDescriptor<?> finalComponentType = ReflectUtils.boxIfPrimitive(componentType);
      if (!finalComponentType.hasUnresolvedParameters()
          && !isIdentityConversion(
              s -> getFactory().createGetterConversions(s).convert(finalComponentType))) {
        Type convertedComponentType =
            getFactory().createTypeConversion(true).convert(componentType);
        ForLoadedType functionType =
            new ForLoadedType(
                createCollectionTransformFunction(
                    componentType.getRawType(),
                    convertedComponentType,
                    (s) -> getFactory().createGetterConversions(s).convert(finalComponentType)));
        stackManipulation = createTransformingContainer(functionType, readListValue);
      } else {
        stackManipulation = readListValue;
      }
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    @Override
    protected StackManipulation convertIterable(TypeDescriptor<?> type) {
      TypeDescriptor<?> componentType =
          Preconditions.checkArgumentNotNull(ReflectUtils.getIterableComponentType(type));
      final TypeDescriptor<?> finalComponentType = ReflectUtils.boxIfPrimitive(componentType);
      if (!finalComponentType.hasUnresolvedParameters()
          && !isIdentityConversion(
              s -> getFactory().createGetterConversions(s).convert(finalComponentType))) {
        if (readValue == IDENTITY_PROBE) {
          return StackManipulation.Illegal.INSTANCE;
        }
        Type convertedComponentType =
            getFactory().createTypeConversion(true).convert(componentType);
        ForLoadedType functionType =
            new ForLoadedType(
                createCollectionTransformFunction(
                    componentType.getRawType(),
                    convertedComponentType,
                    (s) -> getFactory().createGetterConversions(s).convert(finalComponentType)));
        StackManipulation stackManipulation = createTransformingContainer(functionType, readValue);
        return new ShortCircuitReturnNull(readValue, stackManipulation);
      } else {
        return readValue;
      }
    }

    @Override
    protected StackManipulation convertCollection(TypeDescriptor<?> type) {
      TypeDescriptor<?> componentType =
          Preconditions.checkArgumentNotNull(ReflectUtils.getIterableComponentType(type));
      final TypeDescriptor<?> finalComponentType = ReflectUtils.boxIfPrimitive(componentType);
      if (!finalComponentType.hasUnresolvedParameters()
          && !isIdentityConversion(
              s -> getFactory().createGetterConversions(s).convert(finalComponentType))) {
        if (readValue == IDENTITY_PROBE) {
          return StackManipulation.Illegal.INSTANCE;
        }
        Type convertedComponentType =
            getFactory().createTypeConversion(true).convert(componentType);
        ForLoadedType functionType =
            new ForLoadedType(
                createCollectionTransformFunction(
                    componentType.getRawType(),
                    convertedComponentType,
                    (s) -> getFactory().createGetterConversions(s).convert(finalComponentType)));
        StackManipulation stackManipulation = createTransformingContainer(functionType, readValue);
        return new ShortCircuitReturnNull(readValue, stackManipulation);
      } else {
        return readValue;
      }
    }

    @Override
    protected StackManipulation convertList(TypeDescriptor<?> type) {
      TypeDescriptor<?> componentType =
          Preconditions.checkArgumentNotNull(ReflectUtils.getIterableComponentType(type));
      final TypeDescriptor<?> finalComponentType = ReflectUtils.boxIfPrimitive(componentType);
      if (!finalComponentType.hasUnresolvedParameters()
          && !isIdentityConversion(
              s -> getFactory().createGetterConversions(s).convert(finalComponentType))) {
        if (readValue == IDENTITY_PROBE) {
          return StackManipulation.Illegal.INSTANCE;
        }
        Type convertedComponentType =
            getFactory().createTypeConversion(true).convert(componentType);
        ForLoadedType functionType =
            new ForLoadedType(
                createCollectionTransformFunction(
                    componentType.getRawType(),
                    convertedComponentType,
                    (s) -> getFactory().createGetterConversions(s).convert(finalComponentType)));
        StackManipulation stackManipulation = createTransformingContainer(functionType, readValue);
        return new ShortCircuitReturnNull(readValue, stackManipulation);
      } else {
        return readValue;
      }
    }

    @Override
    protected StackManipulation convertMap(TypeDescriptor<?> type) {
      final TypeDescriptor<?> keyType = ReflectUtils.getMapType(type, 0);
      final TypeDescriptor<?> valueType = ReflectUtils.getMapType(type, 1);

      if (!keyType.hasUnresolvedParameters() && !valueType.hasUnresolvedParameters()) {
        boolean keyIdentity =
            isIdentityConversion(s -> getFactory().createGetterConversions(s).convert(keyType));
        boolean valueIdentity =
            isIdentityConversion(s -> getFactory().createGetterConversions(s).convert(valueType));
        if (keyIdentity && valueIdentity) {
          return readValue;
        }
        if (readValue == IDENTITY_PROBE) {
          return StackManipulation.Illegal.INSTANCE;
        }
        StackManipulation loadKeyFn;
        if (keyIdentity) {
          loadKeyFn = loadIdentityFunction();
        } else {
          Type convertedKeyType = getFactory().createTypeConversion(true).convert(keyType);
          ForLoadedType keyFunctionType =
              new ForLoadedType(
                  createCollectionTransformFunction(
                      keyType.getRawType(),
                      convertedKeyType,
                      (s) -> getFactory().createGetterConversions(s).convert(keyType)));
          loadKeyFn = loadFunctionInstance(keyFunctionType);
        }
        StackManipulation loadValueFn;
        if (valueIdentity) {
          loadValueFn = loadIdentityFunction();
        } else {
          Type convertedValueType = getFactory().createTypeConversion(true).convert(valueType);
          ForLoadedType valueFunctionType =
              new ForLoadedType(
                  createCollectionTransformFunction(
                      valueType.getRawType(),
                      convertedValueType,
                      (s) -> getFactory().createGetterConversions(s).convert(valueType)));
          loadValueFn = loadFunctionInstance(valueFunctionType);
        }
        StackManipulation stackManipulation =
            new Compound(
                readValue,
                loadKeyFn,
                loadValueFn,
                MethodInvocation.invoke(
                    BYTE_BUDDY_UTILS_TYPE
                        .getDeclaredMethods()
                        .filter(ElementMatchers.named("getTransformingMap"))
                        .getOnly()));
        return new ShortCircuitReturnNull(readValue, stackManipulation);
      } else {
        return readValue;
      }
    }

    @Override
    protected StackManipulation convertDateTime(TypeDescriptor<?> type) {
      // If the class type is an Instant, then return it.
      if (Instant.class.isAssignableFrom(type.getRawType())) {
        return readValue;
      }

      // For ReadableInstant (e.g. DateTime or ReadableInstant holding an Instant), call toInstant()
      // which returns `this` with zero allocation when the runtime value is already an Instant.
      if (ReadableInstant.class.isAssignableFrom(type.getRawType())) {
        StackManipulation toInstant =
            new Compound(
                readValue,
                TypeCasting.to(READABLE_INSTANT_TYPE),
                MethodInvocation.invoke(
                    READABLE_INSTANT_TYPE
                        .getDeclaredMethods()
                        .filter(
                            ElementMatchers.named("toInstant")
                                .and(ElementMatchers.takesArguments(0)))
                        .getOnly()));
        return new ShortCircuitReturnNull(readValue, toInstant);
      }

      // Otherwise, parameter is a ReadablePartial. Generate:
      //   return new Instant((value.toDateTime(Instant.EPOCH)).getMillis());
      List<StackManipulation> stackManipulations = new ArrayList<>();

      // Create a new instance of the target type.
      stackManipulations.add(TypeCreation.of(INSTANT_TYPE));
      stackManipulations.add(Duplication.SINGLE);

      // Load the parameter and cast it to ReadablePartial.
      stackManipulations.add(readValue);
      stackManipulations.add(TypeCasting.to(READABLE_PARTIAL_TYPE));

      // Get Instant.EPOCH
      stackManipulations.add(
          FieldAccess.forField(
                  INSTANT_TYPE.getDeclaredFields().filter(ElementMatchers.named("EPOCH")).getOnly())
              .read());

      // Call ReadablePartial.toDateTime
      stackManipulations.add(
          MethodInvocation.invoke(
              READABLE_PARTIAL_TYPE
                  .getDeclaredMethods()
                  .filter(
                      ElementMatchers.named("toDateTime")
                          .and(ElementMatchers.takesArguments(READABLE_INSTANT_TYPE)))
                  .getOnly()));

      // Call ReadableInstant.getMillis to extract the millis since the epoch.
      stackManipulations.add(
          MethodInvocation.invoke(
              READABLE_INSTANT_TYPE
                  .getDeclaredMethods()
                  .filter(ElementMatchers.named("getMillis"))
                  .getOnly()));

      // Construct a Instant object containing the millis.
      stackManipulations.add(
          MethodInvocation.invoke(
              INSTANT_TYPE
                  .getDeclaredMethods()
                  .filter(
                      ElementMatchers.isConstructor()
                          .and(ElementMatchers.takesArguments(ForLoadedType.of(long.class))))
                  .getOnly()));

      StackManipulation stackManipulation = new StackManipulation.Compound(stackManipulations);
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    @Override
    protected StackManipulation convertLogicalType(TypeDescriptor<?> type) {
      // Equivalent code: return STATIC_LOGICAL_TYPE.toBaseType(value);
      // where STATIC_LOGICAL_TYPE is one of the JAVA_*_LOGICAL_TYPE static fields on
      // ByteBuddyUtils. The base type is Long (for LocalDate, LocalTime) or Row (for the
      // others); both are reference types so no boxing/casting is needed beyond the invoke.
      StackManipulation stackManipulation =
          new Compound(
              loadLogicalType(type.getRawType()),
              readValue,
              MethodInvocation.invoke(
                  LOGICAL_TYPE_TYPE
                      .getDeclaredMethods()
                      .filter(
                          ElementMatchers.named("toBaseType")
                              .and(ElementMatchers.takesArguments(1)))
                      .getOnly()));
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    @Override
    protected StackManipulation convertByteBuffer(TypeDescriptor<?> type) {
      // Generate the following code:
      // return value.array();

      // We must extract the array from the ByteBuffer before returning.
      // NOTE: we only support array-backed byte buffers in these POJOs. Others (e.g. mmaped
      // files) are not supported.
      StackManipulation stackManipulation =
          new Compound(
              readValue,
              MethodInvocation.invoke(
                  BYTE_BUFFER_TYPE
                      .getDeclaredMethods()
                      .filter(
                          ElementMatchers.named("array")
                              .and(ElementMatchers.returns(BYTE_ARRAY_TYPE)))
                      .getOnly()));
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    @Override
    protected StackManipulation convertCharSequence(TypeDescriptor<?> type) {
      // If the member is a String, then return it.
      if (type.isSubtypeOf(TypeDescriptor.of(String.class))) {
        return readValue;
      }

      // Otherwise, generate the following code:
      // return value.toString();
      StackManipulation stackManipulation =
          new Compound(
              readValue,
              MethodInvocation.invoke(
                  CHAR_SEQUENCE_TYPE
                      .getDeclaredMethods()
                      .filter(
                          ElementMatchers.named("toString").and(ElementMatchers.takesArguments(0)))
                      .getOnly()));
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    @Override
    protected StackManipulation convertPrimitive(TypeDescriptor<?> type) {
      ForLoadedType loadedType = new ForLoadedType(type.getRawType());
      // Box the primitive type.
      return new Compound(
          readValue,
          Assigner.DEFAULT.assign(
              loadedType.asGenericType(), loadedType.asBoxed().asGenericType(), Typing.STATIC));
    }

    @Override
    protected StackManipulation convertEnum(TypeDescriptor<?> type) {
      StackManipulation stackManipulation =
          new Compound(
              readValue,
              MethodInvocation.invoke(
                  ENUM_TYPE
                      .getDeclaredMethods()
                      .filter(
                          ElementMatchers.named("ordinal").and(ElementMatchers.takesArguments(0)))
                      .getOnly()),
              Assigner.DEFAULT.assign(
                  INTEGER_TYPE.asUnboxed().asGenericType(),
                  INTEGER_TYPE.asGenericType(),
                  Typing.STATIC));
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    @Override
    protected StackManipulation convertDefault(TypeDescriptor<?> type) {
      return readValue;
    }
  }

  /**
   * Row is going to call the setter with its internal Java type, however the user object being set
   * might have a different type internally. For example, Row will be calling set with a {@link
   * String} type (for string fields), but the user type might have a {@link StringBuffer} member
   * there. This class generates code to convert between these types.
   */
  public static class ConvertValueForSetter extends TypeConversion<StackManipulation> {
    protected StackManipulation readValue;

    protected ConvertValueForSetter(StackManipulation readValue) {
      this.readValue = readValue;
    }

    protected TypeConversionsFactory getFactory() {
      return DefaultTypeConversionsFactory.INSTANCE;
    }

    @Override
    protected StackManipulation convertArray(TypeDescriptor<?> type) {
      if (readValue == IDENTITY_PROBE) {
        return StackManipulation.Illegal.INSTANCE;
      }
      // Generate the following code:
      // T[] toArray = (T[]) value.toArray(new T[0]);
      // return isPrimitive ? toArray : ArrayUtils.toPrimitive(toArray);

      ForLoadedType loadedType = new ForLoadedType(type.getRawType());
      TypeDescription loadedTypeComponentType = Verify.verifyNotNull(loadedType.getComponentType());

      // The type of the array containing the (possibly) boxed values.
      TypeDescription arrayType =
          TypeDescription.Generic.Builder.rawType(loadedTypeComponentType.asBoxed())
              .asArray()
              .build()
              .asErasure();

      TypeDescriptor<?> componentType = Preconditions.checkArgumentNotNull(type.getComponentType());
      Type rowElementType = getFactory().createTypeConversion(false).convert(componentType);
      final TypeDescriptor<?> arrayElementType = ReflectUtils.boxIfPrimitive(componentType);
      StackManipulation readTransformedValue = readValue;
      if (!arrayElementType.hasUnresolvedParameters()
          && !isIdentityConversion(
              s -> getFactory().createSetterConversions(s).convert(arrayElementType))) {
        ForLoadedType conversionFunction =
            new ForLoadedType(
                createCollectionTransformFunction(
                    TypeDescriptor.of(rowElementType).getRawType(),
                    Primitives.wrap(arrayElementType.getRawType()),
                    (s) -> getFactory().createSetterConversions(s).convert(arrayElementType)));
        readTransformedValue = createTransformingContainer(conversionFunction, readValue);
      }

      // Extract an array from the collection.
      StackManipulation stackManipulation =
          new Compound(
              readTransformedValue,
              TypeCasting.to(COLLECTION_TYPE),
              // Call Collection.toArray(T[[]) to extract the array. Push new T[0] on the stack
              // before
              // calling toArray.
              ArrayFactory.forType(loadedTypeComponentType.asBoxed().asGenericType())
                  .withValues(Collections.emptyList()),
              MethodInvocation.invoke(
                  COLLECTION_TYPE
                      .getDeclaredMethods()
                      .filter(
                          ElementMatchers.named("toArray")
                              .and(
                                  ElementMatchers.takesArguments(
                                      TypeDescription.Generic.Builder.rawType(Object.class)
                                          .asArray()
                                          .build()
                                          .asErasure())))
                      .getOnly()),
              // Cast the result to T[].
              TypeCasting.to(arrayType));

      if (loadedTypeComponentType.isPrimitive()) {
        // The array we extract will be an array of objects. If the pojo field is an array of
        // primitive types, we need to then convert to an array of unboxed objects.
        stackManipulation =
            new StackManipulation.Compound(
                stackManipulation,
                MethodInvocation.invoke(
                    ARRAY_UTILS_TYPE
                        .getDeclaredMethods()
                        .filter(
                            ElementMatchers.named("toPrimitive")
                                .and(ElementMatchers.takesArguments(arrayType)))
                        .getOnly()));
      }
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    private static StackManipulation narrowCollection(
        StackManipulation value, Class<?> rawType, boolean valueIsCollection) {
      String helperName = null;
      if (rawType.equals(Collection.class)) {
        return valueIsCollection ? value : new Compound(value, TypeCasting.to(COLLECTION_TYPE));
      } else if (rawType.equals(Set.class)) {
        helperName = "ensureSet";
      } else if (rawType.equals(HashSet.class)) {
        helperName = "ensureHashSet";
      } else if (rawType.equals(LinkedHashSet.class)) {
        helperName = "ensureLinkedHashSet";
      } else if (rawType.equals(SortedSet.class)) {
        helperName = "ensureSortedSet";
      } else if (rawType.equals(NavigableSet.class) || rawType.equals(TreeSet.class)) {
        helperName = "ensureTreeSet";
      }
      if (helperName != null) {
        return new Compound(
            value,
            MethodInvocation.invoke(
                BYTE_BUDDY_UTILS_TYPE
                    .getDeclaredMethods()
                    .filter(ElementMatchers.named(helperName))
                    .getOnly()));
      }
      return new Compound(value, TypeCasting.to(new ForLoadedType(rawType)));
    }

    private static StackManipulation narrowMap(StackManipulation value, Class<?> rawType) {
      String helperName = null;
      if (rawType.equals(Map.class)) {
        return value;
      } else if (rawType.equals(HashMap.class)) {
        helperName = "ensureHashMap";
      } else if (rawType.equals(LinkedHashMap.class)) {
        helperName = "ensureLinkedHashMap";
      } else if (rawType.equals(SortedMap.class)) {
        helperName = "ensureSortedMap";
      } else if (rawType.equals(NavigableMap.class) || rawType.equals(TreeMap.class)) {
        helperName = "ensureTreeMap";
      } else if (rawType.equals(ConcurrentMap.class) || rawType.equals(ConcurrentHashMap.class)) {
        helperName = "ensureConcurrentHashMap";
      }
      if (helperName != null) {
        return new Compound(
            value,
            MethodInvocation.invoke(
                BYTE_BUDDY_UTILS_TYPE
                    .getDeclaredMethods()
                    .filter(ElementMatchers.named(helperName))
                    .getOnly()));
      }
      return new Compound(value, TypeCasting.to(new ForLoadedType(rawType)));
    }

    @Override
    protected StackManipulation convertIterable(TypeDescriptor<?> type) {
      Class<?> rawType = type.getRawType();
      boolean exactIterable = rawType.equals(Iterable.class);
      final TypeDescriptor<?> iterableElementType =
          Preconditions.checkArgumentNotNull(ReflectUtils.getIterableComponentType(type));
      boolean elemNeedsConversion =
          !iterableElementType.hasUnresolvedParameters()
              && !isIdentityConversion(
                  s -> getFactory().createSetterConversions(s).convert(iterableElementType));
      if (!elemNeedsConversion && exactIterable) {
        return readValue;
      }
      if (readValue == IDENTITY_PROBE) {
        return StackManipulation.Illegal.INSTANCE;
      }
      StackManipulation result = readValue;
      if (elemNeedsConversion) {
        Type rowElementType = getFactory().createTypeConversion(false).convert(iterableElementType);
        ForLoadedType conversionFunction =
            new ForLoadedType(
                createCollectionTransformFunction(
                    TypeDescriptor.of(rowElementType).getRawType(),
                    iterableElementType.getRawType(),
                    (s) -> getFactory().createSetterConversions(s).convert(iterableElementType)));
        result = createTransformingContainer(conversionFunction, readValue);
      }
      if (!exactIterable) {
        result = new Compound(result, TypeCasting.to(new ForLoadedType(rawType)));
      }
      return elemNeedsConversion ? new ShortCircuitReturnNull(readValue, result) : result;
    }

    @Override
    protected StackManipulation convertCollection(TypeDescriptor<?> type) {
      Class<?> rawType = type.getRawType();
      boolean exactCollection = rawType.equals(Collection.class);
      final TypeDescriptor<?> collectionElementType =
          Preconditions.checkArgumentNotNull(ReflectUtils.getIterableComponentType(type));
      boolean elemNeedsConversion =
          !collectionElementType.hasUnresolvedParameters()
              && !isIdentityConversion(
                  s -> getFactory().createSetterConversions(s).convert(collectionElementType));
      if (!elemNeedsConversion && exactCollection) {
        return readValue;
      }
      if (readValue == IDENTITY_PROBE) {
        return StackManipulation.Illegal.INSTANCE;
      }
      StackManipulation result = readValue;
      if (elemNeedsConversion) {
        Type rowElementType =
            getFactory().createTypeConversion(false).convert(collectionElementType);
        ForLoadedType conversionFunction =
            new ForLoadedType(
                createCollectionTransformFunction(
                    TypeDescriptor.of(rowElementType).getRawType(),
                    collectionElementType.getRawType(),
                    (s) -> getFactory().createSetterConversions(s).convert(collectionElementType)));
        result = createTransformingContainer(conversionFunction, readValue);
      }
      StackManipulation narrowed = narrowCollection(result, rawType, !elemNeedsConversion);
      return elemNeedsConversion ? new ShortCircuitReturnNull(readValue, narrowed) : narrowed;
    }

    @Override
    protected StackManipulation convertList(TypeDescriptor<?> type) {
      if (readValue == IDENTITY_PROBE) {
        return StackManipulation.Illegal.INSTANCE;
      }
      Class<?> rawType = type.getRawType();
      final TypeDescriptor<?> collectionElementType =
          Preconditions.checkArgumentNotNull(ReflectUtils.getIterableComponentType(type));
      boolean elemNeedsConversion =
          !collectionElementType.hasUnresolvedParameters()
              && !isIdentityConversion(
                  s -> getFactory().createSetterConversions(s).convert(collectionElementType));
      if (rawType.equals(List.class) || rawType.isAssignableFrom(ArrayList.class)) {
        if (elemNeedsConversion) {
          Type rowElementType =
              getFactory().createTypeConversion(false).convert(collectionElementType);
          ForLoadedType conversionFunction =
              new ForLoadedType(
                  createCollectionTransformFunction(
                      TypeDescriptor.of(rowElementType).getRawType(),
                      collectionElementType.getRawType(),
                      (s) ->
                          getFactory().createSetterConversions(s).convert(collectionElementType)));
          return new Compound(
              readValue,
              loadFunctionInstance(conversionFunction),
              MethodInvocation.invoke(
                  BYTE_BUDDY_UTILS_TYPE
                      .getDeclaredMethods()
                      .filter(ElementMatchers.named("transformToArrayList"))
                      .getOnly()));
        }
        // Materialize into a mutable ArrayList unless the runtime value is already an ArrayList
        // (avoids leaking lazy Lists.transform views or fixed-size Arrays.asList wrappers).
        return new Compound(
            readValue,
            MethodInvocation.invoke(
                BYTE_BUDDY_UTILS_TYPE
                    .getDeclaredMethods()
                    .filter(ElementMatchers.named("ensureArrayList"))
                    .getOnly()));
      }
      StackManipulation result = readValue;
      if (elemNeedsConversion) {
        Type rowElementType =
            getFactory().createTypeConversion(false).convert(collectionElementType);
        ForLoadedType conversionFunction =
            new ForLoadedType(
                createCollectionTransformFunction(
                    TypeDescriptor.of(rowElementType).getRawType(),
                    collectionElementType.getRawType(),
                    (s) -> getFactory().createSetterConversions(s).convert(collectionElementType)));
        result = createTransformingContainer(conversionFunction, readValue);
      }
      StackManipulation narrowed =
          rawType.equals(LinkedList.class)
              ? new Compound(
                  result,
                  MethodInvocation.invoke(
                      BYTE_BUDDY_UTILS_TYPE
                          .getDeclaredMethods()
                          .filter(ElementMatchers.named("ensureLinkedList"))
                          .getOnly()))
              : new Compound(result, TypeCasting.to(new ForLoadedType(rawType)));
      return elemNeedsConversion ? new ShortCircuitReturnNull(readValue, narrowed) : narrowed;
    }

    @Override
    protected StackManipulation convertMap(TypeDescriptor<?> type) {
      Class<?> rawType = type.getRawType();
      boolean exactMap = rawType.equals(Map.class);
      final TypeDescriptor<?> keyElementType =
          Preconditions.checkArgumentNotNull(ReflectUtils.getMapType(type, 0));
      final TypeDescriptor<?> valueElementType =
          Preconditions.checkArgumentNotNull(ReflectUtils.getMapType(type, 1));

      boolean canInspectEntries =
          !keyElementType.hasUnresolvedParameters() && !valueElementType.hasUnresolvedParameters();
      boolean keyIdentity =
          !canInspectEntries
              || isIdentityConversion(
                  s -> getFactory().createSetterConversions(s).convert(keyElementType));
      boolean valueIdentity =
          !canInspectEntries
              || isIdentityConversion(
                  s -> getFactory().createSetterConversions(s).convert(valueElementType));

      if (keyIdentity && valueIdentity && exactMap) {
        return readValue;
      }
      if (readValue == IDENTITY_PROBE) {
        return StackManipulation.Illegal.INSTANCE;
      }
      StackManipulation result = readValue;
      if (!keyIdentity || !valueIdentity) {
        StackManipulation loadKeyFn;
        if (keyIdentity) {
          loadKeyFn = loadIdentityFunction();
        } else {
          Type rowKeyType = getFactory().createTypeConversion(false).convert(keyElementType);
          ForLoadedType keyConversionFunction =
              new ForLoadedType(
                  createCollectionTransformFunction(
                      TypeDescriptor.of(rowKeyType).getRawType(),
                      keyElementType.getRawType(),
                      (s) -> getFactory().createSetterConversions(s).convert(keyElementType)));
          loadKeyFn = loadFunctionInstance(keyConversionFunction);
        }
        StackManipulation loadValueFn;
        if (valueIdentity) {
          loadValueFn = loadIdentityFunction();
        } else {
          Type rowValueType = getFactory().createTypeConversion(false).convert(valueElementType);
          ForLoadedType valueConversionFunction =
              new ForLoadedType(
                  createCollectionTransformFunction(
                      TypeDescriptor.of(rowValueType).getRawType(),
                      valueElementType.getRawType(),
                      (s) -> getFactory().createSetterConversions(s).convert(valueElementType)));
          loadValueFn = loadFunctionInstance(valueConversionFunction);
        }
        result =
            new Compound(
                readValue,
                loadKeyFn,
                loadValueFn,
                MethodInvocation.invoke(
                    BYTE_BUDDY_UTILS_TYPE
                        .getDeclaredMethods()
                        .filter(ElementMatchers.named("getTransformingMap"))
                        .getOnly()));
      }
      StackManipulation narrowed = narrowMap(result, rawType);
      return (!keyIdentity || !valueIdentity)
          ? new ShortCircuitReturnNull(readValue, narrowed)
          : narrowed;
    }

    @Override
    protected StackManipulation convertDateTime(TypeDescriptor<?> type) {
      // Row normalizes DATETIME fields to org.joda.time.Instant and ConvertType casts inputs to
      // Instant before setter conversions run, so Instant and ReadableInstant are exact identities.
      Class<?> rawType = type.getRawType();
      if (rawType.equals(Instant.class) || rawType.equals(ReadableInstant.class)) {
        return readValue;
      }
      // The setter might be called with a different subclass of ReadableInstant than the one stored
      // in this POJO. We must extract the value passed into the setter and copy it into an instance
      // that the POJO can accept.

      // Generate the following code:
      //   return new T(value.getMillis());
      // Unless T is a sub-class of BaseLocal. Then generate:
      //   return new T(value.getMillis(), DateTimeZone.UTC);

      ForLoadedType loadedType = new ForLoadedType(type.getRawType());
      List<StackManipulation> stackManipulations = new ArrayList<>();

      // Create a new instance of the target type.
      stackManipulations.add(TypeCreation.of(loadedType));
      stackManipulations.add(Duplication.SINGLE);
      // Load the parameter and cast it to a ReadableInstant.
      stackManipulations.add(readValue);
      stackManipulations.add(TypeCasting.to(READABLE_INSTANT_TYPE));
      // Call ReadableInstant.getMillis to extract the millis since the epoch.
      stackManipulations.add(
          MethodInvocation.invoke(
              READABLE_INSTANT_TYPE
                  .getDeclaredMethods()
                  .filter(ElementMatchers.named("getMillis"))
                  .getOnly()));

      if (type.isSubtypeOf(TypeDescriptor.of(BaseLocal.class))) {
        // Access DateTimeZone.UTC
        stackManipulations.add(
            FieldAccess.forField(
                    DATE_TIME_ZONE_TYPE
                        .getDeclaredFields()
                        .filter(ElementMatchers.named("UTC"))
                        .getOnly())
                .read());
        // All subclasses of BaseLocal contain a ()(long, DateTimeZone) constructor
        // that takes in a millis and time zone argument. Call that constructor of the field to
        // initialize it.
        stackManipulations.add(
            MethodInvocation.invoke(
                loadedType
                    .getDeclaredMethods()
                    .filter(
                        ElementMatchers.isConstructor()
                            .and(
                                ElementMatchers.takesArguments(
                                    ForLoadedType.of(long.class), DATE_TIME_ZONE_TYPE)))
                    .getOnly()));
      } else {
        // All subclasses of ReadableInstant and ReadablePartial contain a ()(long) constructor
        // that takes in a millis argument. Call that constructor of the field to initialize it.
        stackManipulations.add(
            MethodInvocation.invoke(
                loadedType
                    .getDeclaredMethods()
                    .filter(
                        ElementMatchers.isConstructor()
                            .and(ElementMatchers.takesArguments(ForLoadedType.of(long.class))))
                    .getOnly()));
      }

      StackManipulation stackManipulation = new Compound(stackManipulations);
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    @Override
    protected StackManipulation convertByteBuffer(TypeDescriptor<?> type) {
      // Generate the following code:
      // return ByteBuffer.wrap((byte[]) value);

      // We currently assume that a byte[] setter will always accept a parameter of type byte[].
      StackManipulation stackManipulation =
          new Compound(
              readValue,
              TypeCasting.to(BYTE_ARRAY_TYPE),
              // Create a new ByteBuffer that wraps this byte[].
              MethodInvocation.invoke(
                  BYTE_BUFFER_TYPE
                      .getDeclaredMethods()
                      .filter(
                          ElementMatchers.named("wrap")
                              .and(ElementMatchers.takesArguments(BYTE_ARRAY_TYPE)))
                      .getOnly()));
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    @Override
    protected StackManipulation convertCharSequence(TypeDescriptor<?> type) {
      // If the type is a String, just return it.
      if (type.getRawType().isAssignableFrom(String.class)) {
        return readValue;
      }

      // Otherwise, generate the following code:
      // return new T((CharacterSequence) value).

      ForLoadedType loadedType = new ForLoadedType(type.getRawType());
      StackManipulation stackManipulation =
          new StackManipulation.Compound(
              TypeCreation.of(loadedType),
              Duplication.SINGLE,
              // Load the parameter and cast it to a CharSequence.
              readValue,
              TypeCasting.to(CHAR_SEQUENCE_TYPE),
              // Create an element of the field type that wraps this one.
              MethodInvocation.invoke(
                  loadedType
                      .getDeclaredMethods()
                      .filter(
                          ElementMatchers.isConstructor()
                              .and(ElementMatchers.takesArguments(CHAR_SEQUENCE_TYPE)))
                      .getOnly()));
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    @Override
    protected StackManipulation convertPrimitive(TypeDescriptor<?> type) {
      ForLoadedType valueType = new ForLoadedType(type.getRawType());
      // Unbox the type.
      return new StackManipulation.Compound(
          readValue,
          Assigner.DEFAULT.assign(
              valueType.asBoxed().asGenericType(),
              valueType.asUnboxed().asGenericType(),
              Typing.STATIC));
    }

    @Override
    protected StackManipulation convertEnum(TypeDescriptor<?> type) {
      ForLoadedType loadedType = new ForLoadedType(type.getRawType());

      // Look up enum constant via cached ClassValue<Object[]> to avoid cloning $VALUES per call.
      StackManipulation stackManipulation =
          new Compound(
              ClassConstant.of(loadedType),
              readValue,
              Assigner.DEFAULT.assign(
                  INTEGER_TYPE.asBoxed().asGenericType(),
                  INTEGER_TYPE.asUnboxed().asGenericType(),
                  Typing.STATIC),
              MethodInvocation.invoke(
                  BYTE_BUDDY_UTILS_TYPE
                      .getDeclaredMethods()
                      .filter(ElementMatchers.named("enumConstantForOrdinal"))
                      .getOnly()),
              TypeCasting.to(loadedType));
      return new ShortCircuitReturnNull(readValue, stackManipulation);
    }

    @Override
    protected StackManipulation convertLogicalType(TypeDescriptor<?> type) {
      if (readValue == IDENTITY_PROBE) {
        return StackManipulation.Illegal.INSTANCE;
      }
      // Accepts either the Java input type directly (when FromRowUsingCreator skips toBaseType)
      // or the LogicalType's base representation (for direct caller compatibility), handling null
      // in the typed monomorphic helper.
      return new Compound(
          readValue,
          MethodInvocation.invoke(
              BYTE_BUDDY_UTILS_TYPE
                  .getDeclaredMethods()
                  .filter(ElementMatchers.named(logicalTypeSetterHelperName(type.getRawType())))
                  .getOnly()));
    }

    @Override
    protected StackManipulation convertDefault(TypeDescriptor<?> type) {
      return readValue;
    }
  }

  /**
   * Invokes a constructor registered using SchemaCreate. As constructor parameters might not be in
   * the same order as the schema fields, reorders the parameters as necessary before calling the
   * constructor.
   */
  static class ConstructorCreateInstruction extends InvokeUserCreateInstruction {
    private final Constructor<?> constructor;

    ConstructorCreateInstruction(
        List<FieldValueTypeInformation> fields,
        Class<?> targetClass,
        Constructor<?> constructor,
        TypeConversionsFactory typeConversionsFactory) {
      super(
          fields,
          targetClass,
          Lists.newArrayList(constructor.getParameters()),
          typeConversionsFactory);
      this.constructor = constructor;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    protected StackManipulation beforePushingParameters() {
      // Create the target class.
      ForLoadedType loadedType = new ForLoadedType(targetClass);
      return new StackManipulation.Compound(TypeCreation.of(loadedType), Duplication.SINGLE);
    }

    @Override
    protected StackManipulation afterPushingParameters() {
      return MethodInvocation.invoke(new ForLoadedConstructor(constructor));
    }
  }

  /**
   * Invokes a static factory method registered using SchemaCreate. As the method parameters might
   * not be in the same order as the schema fields, reorders the parameters as necessary before
   * calling the constructor.
   */
  static final class StaticFactoryMethodInstruction extends InvokeUserCreateInstruction {
    private final Method creator;

    StaticFactoryMethodInstruction(
        List<FieldValueTypeInformation> fields,
        Class<?> targetClass,
        Method creator,
        TypeConversionsFactory typeConversionsFactory) {
      super(
          fields, targetClass, Lists.newArrayList(creator.getParameters()), typeConversionsFactory);
      if (!Modifier.isStatic(creator.getModifiers())) {
        throw new IllegalArgumentException("Method " + creator + " is not static");
      }
      this.creator = creator;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    protected StackManipulation afterPushingParameters() {
      return MethodInvocation.invoke(new ForLoadedMethod(creator));
    }
  }

  @SuppressFBWarnings(
      value = "CT_CONSTRUCTOR_THROW",
      justification =
          "Pre-existing finding, not triaged yet."
              + " Making the class final or moving the throwing code"
              + " into a static factory method may fix it.")
  static class InvokeUserCreateInstruction implements Implementation {
    protected final List<FieldValueTypeInformation> fields;
    protected final Class<?> targetClass;
    protected final List<Parameter> parameters;
    protected final Map<Integer, Integer> fieldMapping;
    private final TypeConversionsFactory typeConversionsFactory;

    protected InvokeUserCreateInstruction(
        List<FieldValueTypeInformation> fields,
        Class<?> targetClass,
        List<Parameter> parameters,
        TypeConversionsFactory typeConversionsFactory) {
      this.fields = fields;
      this.targetClass = targetClass;
      this.parameters = parameters;
      this.typeConversionsFactory = typeConversionsFactory;

      // Method parameters might not be in the same order as the schema fields, and the input
      // array to SchemaUserTypeCreator.create is in schema order. Examine the parameter names
      // and compare against field names to calculate the mapping between the two lists.
      Map<String, Integer> fieldsByLogicalName = Maps.newHashMap();
      Map<String, Integer> fieldsByJavaClassMember = Maps.newHashMap();
      for (int i = 0; i < fields.size(); ++i) {
        // Method parameters are allowed to either correspond to the schema field names or to the
        // actual Java field or method names.
        FieldValueTypeInformation fieldValue = checkNotNull(fields.get(i));
        fieldsByLogicalName.put(fieldValue.getName(), i);
        Field field = fieldValue.getField();
        if (field != null) {
          fieldsByJavaClassMember.put(field.getName(), i);
        } else {
          Method method = fieldValue.getMethod();
          if (method != null) {
            String name = ReflectUtils.stripGetterPrefix(method.getName());
            fieldsByJavaClassMember.put(name, i);
          }
        }
      }

      fieldMapping = Maps.newHashMap();
      for (int i = 0; i < parameters.size(); ++i) {
        Parameter parameter = parameters.get(i);
        String paramName = parameter.getName();
        Integer index = fieldsByLogicalName.get(paramName);
        if (index == null) {
          index = fieldsByJavaClassMember.get(paramName);
        }
        if (index == null && paramName.endsWith("$")) {
          // AutoValue appends "$" in some cases
          index = fieldsByJavaClassMember.get(paramName.substring(0, paramName.length() - 1));
        }
        if (index == null) {
          throw new RuntimeException(
              "Creator parameter "
                  + paramName
                  + " Doesn't correspond to a schema field."
                  + " Make sure that you are compiling with -parameters parameter to include"
                  + " constructor parameter information in class files.");
        }
        fieldMapping.put(i, index);
      }
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(final Target implementationTarget) {
      return (methodVisitor, implementationContext, instrumentedMethod) -> {
        // this + method parameters.
        int numLocals = 1 + instrumentedMethod.getParameters().size();

        StackManipulation stackManipulation = beforePushingParameters();

        // Push all creator parameters on the stack.
        TypeConversion<Type> convertType = typeConversionsFactory.createTypeConversion(true);
        for (int i = 0; i < parameters.size(); i++) {
          FieldValueTypeInformation fieldType =
              fields.get(Preconditions.checkStateNotNull(fieldMapping.get(i)));
          ForLoadedType convertedType =
              new ForLoadedType((Class) convertType.convert(fieldType.getType()));

          // The instruction to read the parameter. Use the fieldMapping to reorder parameters as
          // necessary.
          StackManipulation readParameter =
              new StackManipulation.Compound(
                  MethodVariableAccess.REFERENCE.loadFrom(1),
                  IntegerConstant.forValue(Preconditions.checkStateNotNull(fieldMapping.get(i))),
                  ArrayAccess.REFERENCE.load(),
                  TypeCasting.to(convertedType));
          stackManipulation =
              new StackManipulation.Compound(
                  stackManipulation,
                  typeConversionsFactory
                      .createSetterConversions(readParameter)
                      .convert(fieldType.getType()));
        }
        stackManipulation =
            new StackManipulation.Compound(
                stackManipulation, afterPushingParameters(), MethodReturn.REFERENCE);

        StackManipulation.Size size = stackManipulation.apply(methodVisitor, implementationContext);
        return new ByteCodeAppender.Size(size.getMaximalSize(), numLocals);
      };
    }

    protected StackManipulation beforePushingParameters() {
      return new StackManipulation.Compound();
    }

    protected StackManipulation afterPushingParameters() {
      return new StackManipulation.Compound();
    }
  }
}
