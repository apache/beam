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

import com.google.common.primitives.Primitives;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import java.io.Serializable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Type;
import java.util.ServiceLoader;
import javax.annotation.concurrent.GuardedBy;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.asm.AsmVisitorWrapper;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.dynamic.DynamicType;
import net.bytebuddy.dynamic.scaffold.InstrumentedType;
import net.bytebuddy.implementation.Implementation;
import net.bytebuddy.implementation.bytecode.ByteCodeAppender;
import net.bytebuddy.implementation.bytecode.ByteCodeAppender.Size;
import net.bytebuddy.implementation.bytecode.StackManipulation;
import net.bytebuddy.implementation.bytecode.member.MethodReturn;
import net.bytebuddy.implementation.bytecode.member.MethodVariableAccess;
import net.bytebuddy.jar.asm.ClassWriter;
import net.bytebuddy.matcher.ElementMatchers;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.JavaFieldSchema.JavaFieldTypeSupplier;
import org.apache.beam.sdk.schemas.NoSuchSchemaException;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.SchemaRegistry;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.TypeConversionsFactory;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.SerializableFunctions;
import org.apache.beam.sdk.util.common.ReflectHelpers;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Helper functions for converting between equivalent schema types. */
@SuppressWarnings({
  "nullness", // TODO(https://github.com/apache/beam/issues/20497)
  "rawtypes"
})
public class ConvertHelpers {

  private static class SchemaInformationProviders {
    @GuardedBy("lock")
    private static final ServiceLoader<SchemaInformationProvider> INSTANCE =
        ServiceLoader.load(SchemaInformationProvider.class);
  }

  private static final Logger LOG = LoggerFactory.getLogger(ConvertHelpers.class);
  private static final Object lock = new Object();
  private static final ByteBuddy BYTE_BUDDY = new ByteBuddy();
  // Anchored directly to non-parameterized output classes so parameterized container types
  // (e.g. List<UserEnum>) never pin user ClassLoaders on immortal bootstrap JDK classes.
  private static final ClassValue<SerializableFunction<?, ?>> CACHED_PRIMITIVE_CONVERTERS =
      new ClassValue<SerializableFunction<?, ?>>() {
        @Override
        protected SerializableFunction<?, ?> computeValue(Class<?> outputClass) {
          TypeDescriptor<?> resolvedOutputType = TypeDescriptor.of(outputClass);
          Type expectedInputType =
              ByteBuddyUtils.DefaultTypeConversionsFactory.INSTANCE
                  .createTypeConversion(false)
                  .convert(resolvedOutputType);
          return buildConvertPrimitive(
              expectedInputType,
              resolvedOutputType,
              ByteBuddyUtils.DefaultTypeConversionsFactory.INSTANCE);
        }
      };

  /** Return value after converting a schema. */
  @SuppressFBWarnings(
      value = "CT_CONSTRUCTOR_THROW",
      justification =
          "Pre-existing finding, not triaged yet."
              + " Making the class final or moving the throwing code"
              + " into a static factory method may fix it.")
  public static class ConvertedSchemaInformation<T> implements Serializable {
    // If the output type is a composite type, this is the schema coder.
    public final @Nullable SchemaCoder<T> outputSchemaCoder;
    // If the input schema has a single field and the output type's schema matches that field, this
    // is the output type.
    public final @Nullable FieldType unboxedType;

    public ConvertedSchemaInformation(
        @Nullable SchemaCoder<T> outputSchemaCoder, @Nullable FieldType unboxedType) {
      assert outputSchemaCoder != null || unboxedType != null;

      this.outputSchemaCoder = outputSchemaCoder;
      this.unboxedType = unboxedType;
    }
  }

  /** Get the coder used for converting from an inputSchema to a given type. */
  public static <T> ConvertedSchemaInformation<T> getConvertedSchemaInformation(
      Schema inputSchema, TypeDescriptor<T> outputType, SchemaRegistry schemaRegistry) {

    // Try to load schema information from loaded providers
    try {
      synchronized (lock) {
        for (SchemaInformationProvider provider : SchemaInformationProviders.INSTANCE) {
          ConvertedSchemaInformation<T> schemaInformation =
              provider.getConvertedSchemaInformation(inputSchema, outputType);
          if (schemaInformation != null) {
            return schemaInformation;
          }
        }
      }
    } catch (Exception e) {
      LOG.debug("No Schema information from loaded providers found for type {}", outputType, e);
    }

    // Otherwise, try to find a schema for the output type in the schema registry.
    Schema outputSchema = null;
    SchemaCoder<T> outputSchemaCoder = null;
    try {
      outputSchema = schemaRegistry.getSchema(outputType);
      outputSchemaCoder =
          SchemaCoder.of(
              outputSchema,
              outputType,
              schemaRegistry.getToRowFunction(outputType),
              schemaRegistry.getFromRowFunction(outputType));
    } catch (NoSuchSchemaException e) {
      LOG.debug("No schema found for type {}", outputType, e);
    }
    FieldType unboxedType = null;
    // TODO: Properly handle nullable.
    if (outputSchema == null || !outputSchema.assignableToIgnoreNullable(inputSchema)) {
      // The schema is not convertible directly. Attempt to unbox it and see if the schema matches
      // then.
      Schema checkedSchema = inputSchema;
      if (inputSchema.getFieldCount() == 1) {
        unboxedType = inputSchema.getField(0).getType();
        if (unboxedType.getTypeName().isCompositeType()
            && !outputSchema.assignableToIgnoreNullable(unboxedType.getRowSchema())) {
          checkedSchema = unboxedType.getRowSchema();
        } else {
          checkedSchema = null;
        }
      }
      if (checkedSchema != null) {
        throw new RuntimeException(
            "Cannot convert between types that don't have equivalent schemas."
                + " input schema: "
                + checkedSchema
                + " output schema: "
                + outputSchema);
      }
    }
    return new ConvertedSchemaInformation<>(outputSchemaCoder, unboxedType);
  }

  /**
   * Returns whether converting {@code fieldType} to {@code outputTypeDescriptor} via {@link
   * #getConvertPrimitive} is an identity conversion, without generating ByteBuddy bytecode or
   * throwing on incompatible types.
   */
  @Internal
  public static boolean isIdentityPrimitiveConversion(
      FieldType fieldType,
      TypeDescriptor<?> outputTypeDescriptor,
      TypeConversionsFactory typeConversionsFactory) {
    try {
      FieldType expectedFieldType =
          StaticSchemaInference.fieldFromType(outputTypeDescriptor, JavaFieldTypeSupplier.INSTANCE);
      if (!expectedFieldType.equals(fieldType)) {
        return false;
      }
    } catch (RuntimeException e) {
      return false;
    }
    TypeDescriptor<?> outputType = outputTypeDescriptor;
    if (outputType.getRawType().isPrimitive()) {
      outputType = TypeDescriptor.of(Primitives.wrap(outputType.getRawType()));
    }
    final TypeDescriptor<?> resolvedOutputType = outputType;
    return ByteBuddyUtils.isIdentityConversion(
        s -> typeConversionsFactory.createSetterConversions(s).convert(resolvedOutputType));
  }

  /**
   * Returns a function to convert a Row into a primitive type. This only works when the row schema
   * contains a single field, and that field is convertible to the primitive type.
   */
  @SuppressWarnings("unchecked")
  public static <OutputT> SerializableFunction<?, OutputT> getConvertPrimitive(
      FieldType fieldType,
      TypeDescriptor<?> outputTypeDescriptor,
      TypeConversionsFactory typeConversionsFactory) {
    FieldType expectedFieldType =
        StaticSchemaInference.fieldFromType(outputTypeDescriptor, JavaFieldTypeSupplier.INSTANCE);
    if (!expectedFieldType.equals(fieldType)) {
      throw new IllegalArgumentException(
          "Element argument type "
              + outputTypeDescriptor
              + " does not work with expected schema field type "
              + fieldType);
    }

    TypeDescriptor<?> outputType = outputTypeDescriptor;
    if (outputType.getRawType().isPrimitive()) {
      // A SerializableFunction can only return an Object type, so if the DoFn parameter is a
      // primitive type, then box it for the return. The return type will be unboxed before being
      // forwarded to the DoFn parameter.
      outputType = TypeDescriptor.of(Primitives.wrap(outputType.getRawType()));
    }

    final TypeDescriptor<?> resolvedOutputType = outputType;
    // Only cache for the stateless DefaultTypeConversionsFactory and non-parameterized output
    // classes so stateful factories never collide and parameterized container types never pin
    // user ClassLoaders onto bootstrap JDK classes.
    if (typeConversionsFactory.getClass() == ByteBuddyUtils.DefaultTypeConversionsFactory.class
        && resolvedOutputType.getType() instanceof Class<?>) {
      return (SerializableFunction<?, OutputT>)
          CACHED_PRIMITIVE_CONVERTERS.get(resolvedOutputType.getRawType());
    }
    Type expectedInputType =
        typeConversionsFactory.createTypeConversion(false).convert(outputTypeDescriptor);
    return (SerializableFunction<?, OutputT>)
        buildConvertPrimitive(expectedInputType, resolvedOutputType, typeConversionsFactory);
  }

  @SuppressWarnings("unchecked")
  private static SerializableFunction<?, ?> buildConvertPrimitive(
      Type expectedInputType,
      TypeDescriptor<?> resolvedOutputType,
      TypeConversionsFactory typeConversionsFactory) {
    if (ByteBuddyUtils.isIdentityConversion(
        s -> typeConversionsFactory.createSetterConversions(s).convert(resolvedOutputType))) {
      return SerializableFunctions.identity();
    }
    TypeDescription.Generic genericType =
        TypeDescription.Generic.Builder.parameterizedType(
                SerializableFunction.class, expectedInputType, resolvedOutputType.getType())
            .build();
    DynamicType.Builder<SerializableFunction> builder =
        (DynamicType.Builder<SerializableFunction>) BYTE_BUDDY.subclass(genericType);

    try {
      return builder
          .visit(new AsmVisitorWrapper.ForDeclaredMethods().writerFlags(ClassWriter.COMPUTE_FRAMES))
          .method(ElementMatchers.named("apply"))
          .intercept(new ConvertPrimitiveInstruction(resolvedOutputType, typeConversionsFactory))
          .make()
          .load(
              ReflectHelpers.findClassLoader(), getClassLoadingStrategy(SerializableFunction.class))
          .getLoaded()
          .getDeclaredConstructor()
          .newInstance();
    } catch (InstantiationException
        | IllegalAccessException
        | NoSuchMethodException
        | InvocationTargetException e) {
      throw new RuntimeException(e);
    }
  }

  static class ConvertPrimitiveInstruction implements Implementation {
    private final TypeDescriptor<?> outputFieldType;
    private final TypeConversionsFactory typeConversionsFactory;

    public ConvertPrimitiveInstruction(
        TypeDescriptor<?> outputFieldType, TypeConversionsFactory typeConversionsFactory) {
      this.outputFieldType = outputFieldType;
      this.typeConversionsFactory = typeConversionsFactory;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(final Target implementationTarget) {
      return (methodVisitor, implementationContext, instrumentedMethod) -> {
        int numLocals = 1 + instrumentedMethod.getParameters().size();

        // Method param is offset 1 (offset 0 is the this parameter).
        StackManipulation readValue = MethodVariableAccess.REFERENCE.loadFrom(1);
        StackManipulation stackManipulation =
            new StackManipulation.Compound(
                typeConversionsFactory.createSetterConversions(readValue).convert(outputFieldType),
                MethodReturn.REFERENCE);

        StackManipulation.Size size = stackManipulation.apply(methodVisitor, implementationContext);
        return new Size(size.getMaximalSize(), numLocals);
      };
    }
  }
}
