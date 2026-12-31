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

import static org.apache.beam.sdk.util.ByteBuddyUtils.getClassLoadingStrategy;

import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.asm.AsmVisitorWrapper;
import net.bytebuddy.description.field.FieldDescription.ForLoadedField;
import net.bytebuddy.description.modifier.Ownership;
import net.bytebuddy.description.modifier.Visibility;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.description.type.TypeDescription.ForLoadedType;
import net.bytebuddy.dynamic.DynamicType;
import net.bytebuddy.dynamic.scaffold.InstrumentedType;
import net.bytebuddy.implementation.FixedValue;
import net.bytebuddy.implementation.Implementation;
import net.bytebuddy.implementation.bytecode.ByteCodeAppender;
import net.bytebuddy.implementation.bytecode.ByteCodeAppender.Size;
import net.bytebuddy.implementation.bytecode.Duplication;
import net.bytebuddy.implementation.bytecode.StackManipulation;
import net.bytebuddy.implementation.bytecode.TypeCreation;
import net.bytebuddy.implementation.bytecode.assign.TypeCasting;
import net.bytebuddy.implementation.bytecode.collection.ArrayAccess;
import net.bytebuddy.implementation.bytecode.constant.IntegerConstant;
import net.bytebuddy.implementation.bytecode.member.FieldAccess;
import net.bytebuddy.implementation.bytecode.member.MethodInvocation;
import net.bytebuddy.implementation.bytecode.member.MethodReturn;
import net.bytebuddy.implementation.bytecode.member.MethodVariableAccess;
import net.bytebuddy.jar.asm.ClassWriter;
import net.bytebuddy.jar.asm.Opcodes;
import net.bytebuddy.matcher.ElementMatchers;
import org.apache.beam.sdk.schemas.FieldValueGetter;
import org.apache.beam.sdk.schemas.FieldValueSetter;
import org.apache.beam.sdk.schemas.FieldValueTypeInformation;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.SchemaUserTypeCreator;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.ConstructorCreateInstruction;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.InjectPackageStrategy;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.StaticFactoryMethodInstruction;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.TypeConversion;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.TypeConversionsFactory;
import org.apache.beam.sdk.schemas.utils.ReflectUtils.TypeDescriptorWithSchema;
import org.apache.beam.sdk.util.common.ReflectHelpers;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.NonNull;

/** A set of utilities to generate getter and setter classes for POJOs. */
@SuppressWarnings({
  "nullness", // TODO(https://github.com/apache/beam/issues/20497)
  "rawtypes" // TODO(https://github.com/apache/beam/issues/20447)
})
public class POJOUtils {

  public static Schema schemaFromPojoClass(
      TypeDescriptor<?> typeDescriptor, FieldValueTypeSupplier fieldValueTypeSupplier) {
    return StaticSchemaInference.schemaFromClass(typeDescriptor, fieldValueTypeSupplier);
  }

  // Static ByteBuddy instance used by all helpers.
  private static final ByteBuddy BYTE_BUDDY = new ByteBuddy();

  private static final Map<TypeDescriptorWithSchema<?>, List<FieldValueTypeInformation>>
      CACHED_FIELD_TYPES = Maps.newConcurrentMap();

  public static List<FieldValueTypeInformation> getFieldTypes(
      TypeDescriptor<?> typeDescriptor,
      Schema schema,
      FieldValueTypeSupplier fieldValueTypeSupplier) {
    return CACHED_FIELD_TYPES.computeIfAbsent(
        TypeDescriptorWithSchema.create(typeDescriptor, schema),
        c -> fieldValueTypeSupplier.get(typeDescriptor, schema));
  }

  // The list of getters for a class is cached, so we only create the classes the first time
  // getSetters is called.
  private static final Map<TypeDescriptorWithSchema<?>, List<FieldValueGetter<?, ?>>>
      CACHED_GETTERS = Maps.newConcurrentMap();

  public static <T> List<FieldValueGetter<@NonNull T, Object>> getGetters(
      TypeDescriptor<T> typeDescriptor,
      Schema schema,
      FieldValueTypeSupplier fieldValueTypeSupplier,
      TypeConversionsFactory typeConversionsFactory) {
    // Return the getters ordered by their position in the schema.
    return (List)
        CACHED_GETTERS.computeIfAbsent(
            TypeDescriptorWithSchema.create(typeDescriptor, schema),
            c -> {
              List<FieldValueTypeInformation> types =
                  fieldValueTypeSupplier.get(typeDescriptor, schema);
              List<FieldValueGetter<@NonNull T, Object>> getters =
                  types.stream()
                      .<FieldValueGetter<@NonNull T, Object>>map(
                          t -> POJOUtils.createGetter(t, typeConversionsFactory))
                      .collect(Collectors.toList());
              if (getters.size() != schema.getFieldCount()) {
                throw new RuntimeException(
                    "Was not able to generate getters for schema: "
                        + schema
                        + " class: "
                        + typeDescriptor);
              }
              return (List) getters;
            });
  }

  // The list of constructors for a class is cached, so we only create the classes the first time
  // getConstructor is called.
  public static final Map<TypeDescriptorWithSchema<?>, SchemaUserTypeCreator> CACHED_CREATORS =
      Maps.newConcurrentMap();

  public static <T> SchemaUserTypeCreator getSetFieldCreator(
      TypeDescriptor<T> typeDescriptor,
      Schema schema,
      FieldValueTypeSupplier fieldValueTypeSupplier,
      TypeConversionsFactory typeConversionsFactory) {
    return CACHED_CREATORS.computeIfAbsent(
        TypeDescriptorWithSchema.create(typeDescriptor, schema),
        c -> {
          List<FieldValueTypeInformation> types =
              fieldValueTypeSupplier.get(typeDescriptor, schema);
          return createSetFieldCreator(
              typeDescriptor.getRawType(), schema, types, typeConversionsFactory);
        });
  }

  // Maximum fields inlined into a single create(Object[]) method before splitting into chunked
  // static helpers so wide POJOs stay well below HotSpot C2's 8KB HugeMethodLimit.
  private static final int MAX_INLINED_CREATOR_FIELDS = 128;
  private static final int CREATOR_CHUNK_SIZE = 64;

  private static <T> SchemaUserTypeCreator createSetFieldCreator(
      Class<T> clazz,
      Schema schema,
      List<FieldValueTypeInformation> types,
      TypeConversionsFactory typeConversionsFactory) {
    try {
      DynamicType.Builder<SchemaUserTypeCreator> builder =
          BYTE_BUDDY.with(new InjectPackageStrategy(clazz)).subclass(SchemaUserTypeCreator.class);
      if (types.size() <= MAX_INLINED_CREATOR_FIELDS) {
        builder =
            builder
                .method(ElementMatchers.named("create"))
                .intercept(new SetFieldCreateInstruction(types, clazz, typeConversionsFactory));
      } else {
        int chunkCount = (types.size() + CREATOR_CHUNK_SIZE - 1) / CREATOR_CHUNK_SIZE;
        for (int c = 0; c < chunkCount; c++) {
          int start = c * CREATOR_CHUNK_SIZE;
          int end = Math.min(start + CREATOR_CHUNK_SIZE, types.size());
          builder =
              builder
                  .defineMethod("setChunk" + c, void.class, Visibility.PRIVATE, Ownership.STATIC)
                  .withParameters(clazz, Object[].class)
                  .intercept(
                      new SetFieldChunkInstruction(types, start, end, typeConversionsFactory));
        }
        builder =
            builder
                .method(ElementMatchers.named("create"))
                .intercept(new ChunkedSetFieldCreateInstruction(clazz, chunkCount));
      }

      return builder
          .visit(new AsmVisitorWrapper.ForDeclaredMethods().writerFlags(ClassWriter.COMPUTE_FRAMES))
          .make()
          .load(
              ReflectHelpers.findClassLoader(clazz.getClassLoader()),
              getClassLoadingStrategy(clazz))
          .getLoaded()
          .getDeclaredConstructor()
          .newInstance();
    } catch (InstantiationException
        | IllegalAccessException
        | IllegalStateException
        | NoSuchMethodException
        | InvocationTargetException e) {
      throw new RuntimeException(
          String.format(
              "Unable to generate a creator for POJO '%s' with inferred schema: %s%nNote POJOs must"
                  + " have a zero-argument constructor, or a constructor annotated with"
                  + " @SchemaCreate.",
              clazz, schema));
    }
  }

  public static <T> SchemaUserTypeCreator getConstructorCreator(
      TypeDescriptor<T> typeDescriptor,
      Constructor<T> constructor,
      Schema schema,
      FieldValueTypeSupplier fieldValueTypeSupplier,
      TypeConversionsFactory typeConversionsFactory) {
    return CACHED_CREATORS.computeIfAbsent(
        TypeDescriptorWithSchema.create(typeDescriptor, schema),
        c -> {
          List<FieldValueTypeInformation> types =
              fieldValueTypeSupplier.get(typeDescriptor, schema);
          return POJOUtils.createConstructorCreator(
              typeDescriptor.getRawType(), constructor, schema, types, typeConversionsFactory);
        });
  }

  public static <T> SchemaUserTypeCreator createConstructorCreator(
      Class<? super T> clazz,
      Constructor<T> constructor,
      Schema schema,
      List<FieldValueTypeInformation> types,
      TypeConversionsFactory typeConversionsFactory) {
    try {
      DynamicType.Builder<SchemaUserTypeCreator> builder =
          BYTE_BUDDY
              .with(new InjectPackageStrategy(clazz))
              .subclass(SchemaUserTypeCreator.class)
              .method(ElementMatchers.named("create"))
              .intercept(
                  new ConstructorCreateInstruction(
                      types, clazz, constructor, typeConversionsFactory));

      return builder
          .visit(new AsmVisitorWrapper.ForDeclaredMethods().writerFlags(ClassWriter.COMPUTE_FRAMES))
          .make()
          .load(
              ReflectHelpers.findClassLoader(clazz.getClassLoader()),
              getClassLoadingStrategy(clazz))
          .getLoaded()
          .getDeclaredConstructor()
          .newInstance();
    } catch (InstantiationException
        | IllegalAccessException
        | NoSuchMethodException
        | InvocationTargetException e) {
      throw new RuntimeException(
          "Unable to generate a creator for " + clazz + " with schema " + schema);
    }
  }

  public static SchemaUserTypeCreator getStaticCreator(
      TypeDescriptor<?> typeDescriptor,
      Method creator,
      Schema schema,
      FieldValueTypeSupplier fieldValueTypeSupplier,
      TypeConversionsFactory typeConversionsFactory) {
    return CACHED_CREATORS.computeIfAbsent(
        TypeDescriptorWithSchema.create(typeDescriptor, schema),
        c -> {
          List<FieldValueTypeInformation> types =
              fieldValueTypeSupplier.get(typeDescriptor, schema);
          return createStaticCreator(
              typeDescriptor.getRawType(), creator, schema, types, typeConversionsFactory);
        });
  }

  public static <T> SchemaUserTypeCreator createStaticCreator(
      Class<T> clazz,
      Method creator,
      Schema schema,
      List<FieldValueTypeInformation> types,
      TypeConversionsFactory typeConversionsFactory) {
    try {
      DynamicType.Builder<SchemaUserTypeCreator> builder =
          BYTE_BUDDY
              .with(new InjectPackageStrategy(clazz))
              .subclass(SchemaUserTypeCreator.class)
              .method(ElementMatchers.named("create"))
              .intercept(
                  new StaticFactoryMethodInstruction(
                      types, clazz, creator, typeConversionsFactory));

      return builder
          .visit(new AsmVisitorWrapper.ForDeclaredMethods().writerFlags(ClassWriter.COMPUTE_FRAMES))
          .make()
          .load(ReflectHelpers.findClassLoader(), getClassLoadingStrategy(clazz))
          .getLoaded()
          .getDeclaredConstructor()
          .newInstance();
    } catch (InstantiationException
        | IllegalAccessException
        | NoSuchMethodException
        | InvocationTargetException e) {
      throw new RuntimeException(
          "Unable to generate a creator for class " + clazz + " with schema " + schema);
    }
  }

  /**
   * Generate the following {@link FieldValueSetter} class for the {@link Field}.
   *
   * <pre><code>
   *   class Getter implements {@literal FieldValueGetter<POJO, FieldType>} {
   *     {@literal @}Override public String name() { return field.getName(); }
   *     {@literal @}Override public Class type() { return field.getType(); }
   *     {@literal @}Override public FieldType get(POJO pojo) {
   *        return convert(pojo.field);
   *      }
   *   }
   * </code></pre>
   */
  static <ObjectT, ValueT> FieldValueGetter<@NonNull ObjectT, ValueT> createGetter(
      FieldValueTypeInformation typeInformation, TypeConversionsFactory typeConversionsFactory) {
    Field field = Preconditions.checkNotNull(typeInformation.getField());
    DynamicType.Builder<FieldValueGetter<@NonNull ObjectT, ValueT>> builder =
        ByteBuddyUtils.subclassGetterInterface(
            BYTE_BUDDY,
            field.getDeclaringClass(),
            typeConversionsFactory.createTypeConversion(false).convert(typeInformation.getType()));
    builder = implementGetterMethods(builder, typeInformation, typeConversionsFactory);
    try {
      return builder
          .visit(new AsmVisitorWrapper.ForDeclaredMethods().writerFlags(ClassWriter.COMPUTE_FRAMES))
          .make()
          .load(
              ReflectHelpers.findClassLoader(field.getDeclaringClass().getClassLoader()),
              getClassLoadingStrategy(field.getDeclaringClass()))
          .getLoaded()
          .getDeclaredConstructor()
          .newInstance();
    } catch (InstantiationException
        | IllegalAccessException
        | NoSuchMethodException
        | InvocationTargetException e) {
      throw new RuntimeException("Unable to generate a getter for field '" + field + "'.", e);
    }
  }

  private static <ObjectT, ValueT>
      DynamicType.Builder<FieldValueGetter<@NonNull ObjectT, ValueT>> implementGetterMethods(
          DynamicType.Builder<FieldValueGetter<@NonNull ObjectT, ValueT>> builder,
          FieldValueTypeInformation typeInformation,
          TypeConversionsFactory typeConversionsFactory) {
    builder =
        builder
            .method(ElementMatchers.named("name"))
            .intercept(FixedValue.reference(typeInformation.getName()))
            .method(ElementMatchers.named("get"))
            .intercept(new ReadFieldInstruction(typeInformation, typeConversionsFactory));
    if (typeConversionsFactory.getClass() == ByteBuddyUtils.DefaultTypeConversionsFactory.class
        && ByteBuddyUtils.inferredLogicalTypeFor(typeInformation.getRawType()) != null) {
      builder =
          builder
              .implement(ByteBuddyUtils.DirectLogicalTypeGetter.class)
              .method(ElementMatchers.named("getRaw"))
              .intercept(new ReadRawFieldInstruction(typeInformation));
    }
    return builder;
  }

  // Reads the raw POJO field directly without logical-type toBaseType conversion.
  private static class ReadRawFieldInstruction implements Implementation {
    private final FieldValueTypeInformation typeInformation;

    ReadRawFieldInstruction(FieldValueTypeInformation typeInformation) {
      this.typeInformation = typeInformation;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(final Target implementationTarget) {
      return (methodVisitor, implementationContext, instrumentedMethod) -> {
        int numLocals = 1 + instrumentedMethod.getParameters().size();
        StackManipulation cast =
            typeInformation.getRawType().isAssignableFrom(typeInformation.getField().getType())
                ? StackManipulation.Trivial.INSTANCE
                : TypeCasting.to(TypeDescription.ForLoadedType.of(typeInformation.getRawType()));
        StackManipulation stackManipulation =
            new StackManipulation.Compound(
                MethodVariableAccess.REFERENCE.loadFrom(1),
                FieldAccess.forField(new ForLoadedField(typeInformation.getField())).read(),
                cast,
                MethodReturn.REFERENCE);
        StackManipulation.Size size = stackManipulation.apply(methodVisitor, implementationContext);
        return new Size(size.getMaximalSize(), numLocals);
      };
    }
  }

  // Implements a method to read a public field out of an object.
  static class ReadFieldInstruction implements Implementation {
    // Field that will be read.
    private final FieldValueTypeInformation typeInformation;
    private final TypeConversionsFactory typeConversionsFactory;

    ReadFieldInstruction(
        FieldValueTypeInformation typeInformation, TypeConversionsFactory typeConversionsFactory) {
      this.typeInformation = typeInformation;
      this.typeConversionsFactory = typeConversionsFactory;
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

        StackManipulation cast =
            typeInformation.getRawType().isAssignableFrom(typeInformation.getField().getType())
                ? StackManipulation.Trivial.INSTANCE
                : TypeCasting.to(TypeDescription.ForLoadedType.of(typeInformation.getRawType()));

        // StackManipulation that will read the value from the class field.
        Field field = typeInformation.getField();
        StackManipulation readValue =
            new StackManipulation.Compound(
                // Method param is offset 1 (offset 0 is the this parameter).
                MethodVariableAccess.REFERENCE.loadFrom(1),
                // Read the field from the object.
                FieldAccess.forField(new ForLoadedField(field)).read(),
                cast);

        StackManipulation stackManipulation;
        if (!field.getType().isPrimitive()
            && !ByteBuddyUtils.isIdentityConversion(
                s ->
                    typeConversionsFactory
                        .createGetterConversions(s)
                        .convert(typeInformation.getType()))) {
          // Spill non-primitive field once so null checks do not re-read a mutable field.
          int tempLocal = numLocals;
          numLocals++;
          StackManipulation loadTemp = MethodVariableAccess.REFERENCE.loadFrom(tempLocal);
          stackManipulation =
              new StackManipulation.Compound(
                  readValue,
                  MethodVariableAccess.REFERENCE.storeAt(tempLocal),
                  typeConversionsFactory
                      .createGetterConversions(loadTemp)
                      .convert(typeInformation.getType()),
                  MethodReturn.REFERENCE);
        } else {
          stackManipulation =
              new StackManipulation.Compound(
                  typeConversionsFactory
                      .createGetterConversions(readValue)
                      .convert(typeInformation.getType()),
                  MethodReturn.REFERENCE);
        }

        StackManipulation.Size size = stackManipulation.apply(methodVisitor, implementationContext);
        return new Size(size.getMaximalSize(), numLocals);
      };
    }
  }

  // Implements a method to set a public field in an object.
  static class SetFieldInstruction implements Implementation {
    // Field that will be read.
    private Field field;
    private final TypeConversionsFactory typeConversionsFactory;

    SetFieldInstruction(Field field, TypeConversionsFactory typeConversionsFactory) {
      this.field = field;
      this.typeConversionsFactory = typeConversionsFactory;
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

        // The instruction to read the field.
        StackManipulation readField = MethodVariableAccess.REFERENCE.loadFrom(2);

        // Read the object onto the stack.
        StackManipulation stackManipulation =
            new StackManipulation.Compound(
                // Object param is offset 1.
                MethodVariableAccess.REFERENCE.loadFrom(1),
                // Do any conversions necessary.
                typeConversionsFactory
                    .createSetterConversions(readField)
                    .convert(TypeDescriptor.of(field.getType())),
                // Now update the field and return void.
                FieldAccess.forField(new ForLoadedField(field)).write(),
                MethodReturn.VOID);

        StackManipulation.Size size = stackManipulation.apply(methodVisitor, implementationContext);
        return new Size(size.getMaximalSize(), numLocals);
      };
    }
  }

  // Implements a method to construct an object.
  static class SetFieldCreateInstruction implements Implementation {
    private final List<FieldValueTypeInformation> typeInformations;
    private final Class<?> pojoClass;
    private final TypeConversionsFactory typeConversionsFactory;

    SetFieldCreateInstruction(
        List<FieldValueTypeInformation> typeInformations,
        Class<?> pojoClass,
        TypeConversionsFactory typeConversionsFactory) {
      this.typeInformations = typeInformations;
      this.pojoClass = pojoClass;
      this.typeConversionsFactory = typeConversionsFactory;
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

        // Create the POJO class.
        ForLoadedType loadedType = new ForLoadedType(pojoClass);
        StackManipulation stackManipulation =
            new StackManipulation.Compound(
                TypeCreation.of(loadedType),
                Duplication.SINGLE,
                MethodInvocation.invoke(
                    loadedType
                        .getDeclaredMethods()
                        .filter(
                            ElementMatchers.isConstructor().and(ElementMatchers.takesArguments(0)))
                        .getOnly()));

        // The types in the POJO might be the types returned by Beam's Row class,
        // so we have to convert the types used by Beam's Row class.
        TypeConversion<Type> convertType = typeConversionsFactory.createTypeConversion(true);
        for (int i = 0; i < typeInformations.size(); ++i) {
          FieldValueTypeInformation typeInformation = typeInformations.get(i);
          Field field = typeInformation.getField();

          ForLoadedType convertedType =
              new ForLoadedType((Class) convertType.convert(typeInformation.getType()));
          StackManipulation castParam =
              convertedType.represents(Object.class)
                  ? StackManipulation.Trivial.INSTANCE
                  : TypeCasting.to(convertedType);

          // The instruction to read the parameter.
          StackManipulation readParameter =
              new StackManipulation.Compound(
                  MethodVariableAccess.REFERENCE.loadFrom(1),
                  IntegerConstant.forValue(i),
                  ArrayAccess.REFERENCE.load(),
                  castParam);

          StackManipulation updateField =
              new StackManipulation.Compound(
                  // Duplicate object reference.
                  Duplication.SINGLE,
                  // Do any conversions necessary.
                  typeConversionsFactory
                      .createSetterConversions(readParameter)
                      .convert(typeInformation.getType()),
                  // Now update the field.
                  FieldAccess.forField(new ForLoadedField(field)).write());
          stackManipulation = new StackManipulation.Compound(stackManipulation, updateField);
        }
        stackManipulation =
            new StackManipulation.Compound(stackManipulation, MethodReturn.REFERENCE);

        StackManipulation.Size size = stackManipulation.apply(methodVisitor, implementationContext);
        return new Size(size.getMaximalSize(), numLocals);
      };
    }
  }

  // Instantiates a wide POJO and delegates field population to private static chunk helpers.
  private static final class ChunkedSetFieldCreateInstruction implements Implementation {
    private final Class<?> pojoClass;
    private final int chunkCount;

    ChunkedSetFieldCreateInstruction(Class<?> pojoClass, int chunkCount) {
      this.pojoClass = pojoClass;
      this.chunkCount = chunkCount;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(final Target implementationTarget) {
      return (mv, implementationContext, instrumentedMethod) -> {
        String ownerInternal = implementationTarget.getInstrumentedType().getInternalName();
        String chunkDesc =
            "(" + net.bytebuddy.jar.asm.Type.getDescriptor(pojoClass) + "[Ljava/lang/Object;)V";
        // Slots: 0=this, 1=params, 2=pojoInstance
        // Resolve the zero-arg constructor via ByteBuddy identically to SetFieldCreateInstruction
        // so missing no-arg constructors fail at generation time with IllegalStateException
        // (wrapped by createSetFieldCreator into its descriptive RuntimeException).
        ForLoadedType loadedType = new ForLoadedType(pojoClass);
        new StackManipulation.Compound(
                TypeCreation.of(loadedType),
                Duplication.SINGLE,
                MethodInvocation.invoke(
                    loadedType
                        .getDeclaredMethods()
                        .filter(
                            ElementMatchers.isConstructor().and(ElementMatchers.takesArguments(0)))
                        .getOnly()))
            .apply(mv, implementationContext);
        mv.visitVarInsn(Opcodes.ASTORE, 2);
        for (int c = 0; c < chunkCount; c++) {
          mv.visitVarInsn(Opcodes.ALOAD, 2);
          mv.visitVarInsn(Opcodes.ALOAD, 1);
          mv.visitMethodInsn(Opcodes.INVOKESTATIC, ownerInternal, "setChunk" + c, chunkDesc, false);
        }
        mv.visitVarInsn(Opcodes.ALOAD, 2);
        mv.visitInsn(Opcodes.ARETURN);
        return new Size(2, 3);
      };
    }
  }

  // Populates a slice [start, end) of public POJO fields inside a private static chunk method.
  private static final class SetFieldChunkInstruction implements Implementation {
    private final List<FieldValueTypeInformation> typeInformations;
    private final int start;
    private final int end;
    private final TypeConversionsFactory typeConversionsFactory;

    SetFieldChunkInstruction(
        List<FieldValueTypeInformation> typeInformations,
        int start,
        int end,
        TypeConversionsFactory typeConversionsFactory) {
      this.typeInformations = typeInformations;
      this.start = start;
      this.end = end;
      this.typeConversionsFactory = typeConversionsFactory;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(final Target implementationTarget) {
      return (methodVisitor, implementationContext, instrumentedMethod) -> {
        // Static method slots: 0=pojoInstance, 1=params
        int numLocals = 2;
        TypeConversion<Type> convertType = typeConversionsFactory.createTypeConversion(true);
        List<StackManipulation> ops = new ArrayList<>((end - start) + 1);
        for (int i = start; i < end; ++i) {
          FieldValueTypeInformation typeInformation = typeInformations.get(i);
          Field field = typeInformation.getField();
          ForLoadedType convertedType =
              new ForLoadedType((Class) convertType.convert(typeInformation.getType()));
          StackManipulation castParam =
              convertedType.represents(Object.class)
                  ? StackManipulation.Trivial.INSTANCE
                  : TypeCasting.to(convertedType);
          StackManipulation readParameter =
              new StackManipulation.Compound(
                  MethodVariableAccess.REFERENCE.loadFrom(1),
                  IntegerConstant.forValue(i),
                  ArrayAccess.REFERENCE.load(),
                  castParam);
          ops.add(
              new StackManipulation.Compound(
                  MethodVariableAccess.REFERENCE.loadFrom(0),
                  typeConversionsFactory
                      .createSetterConversions(readParameter)
                      .convert(typeInformation.getType()),
                  FieldAccess.forField(new ForLoadedField(field)).write()));
        }
        ops.add(MethodReturn.VOID);
        StackManipulation.Size size =
            new StackManipulation.Compound(ops).apply(methodVisitor, implementationContext);
        return new Size(size.getMaximalSize(), numLocals);
      };
    }
  }
}
