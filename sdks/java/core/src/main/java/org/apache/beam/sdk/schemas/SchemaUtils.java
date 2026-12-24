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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.SerializableFunctions;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;

/** A set of utility functions for schemas. */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class SchemaUtils {
  private static final String INDENT = "  ";
  private static final Class<?> IDENTITY_FN_CLASS = SerializableFunctions.identity().getClass();

  /**
   * Returns {@code true} if {@code fn} is Beam's built-in identity {@link SerializableFunction}
   * returned by {@link SerializableFunctions#identity()}.
   */
  @Internal
  public static boolean isIdentityFunction(@Nullable SerializableFunction<?, ?> fn) {
    return fn != null && fn.getClass() == IDENTITY_FN_CLASS;
  }

  /**
   * Attempts to resolve a single-field non-wildcard {@link FieldAccessDescriptor} (with no
   * intermediate collection/map qualifiers; leaf {@code ALL} qualifiers are permitted) into an
   * array of field indices from {@code schema} down to the leaf field, or returns {@code null} if
   * the descriptor cannot be evaluated via direct indexed traversal.
   */
  @Internal
  public static int @Nullable [] tryResolveSingleFieldPath(
      Schema schema, FieldAccessDescriptor resolved) {
    if (resolved.getAllFields()) {
      return null;
    }
    Schema current = schema;
    FieldAccessDescriptor cur = resolved;
    List<Integer> path = new ArrayList<>(4);
    while (true) {
      Map<FieldAccessDescriptor.FieldDescriptor, FieldAccessDescriptor> nested =
          cur.getNestedFieldsAccessed();
      if (!cur.getFieldsAccessed().isEmpty()) {
        if (!nested.isEmpty() || cur.getFieldsAccessed().size() != 1) {
          return null;
        }
        FieldAccessDescriptor.FieldDescriptor fd = cur.getFieldsAccessed().iterator().next();
        // FieldAccessDescriptor.resolve attaches ListQualifier.ALL / MapQualifier.ALL to leaf
        // ARRAY/ITERABLE/MAP fields; selecting the whole leaf container is still row.getValue(id).
        // Intermediate collection/map qualifiers still fall back below.
        for (FieldAccessDescriptor.FieldDescriptor.Qualifier q : fd.getQualifiers()) {
          if (q.getKind() == FieldAccessDescriptor.FieldDescriptor.Qualifier.Kind.LIST) {
            if (q.getList() != FieldAccessDescriptor.FieldDescriptor.ListQualifier.ALL) {
              return null;
            }
          } else if (q.getKind() == FieldAccessDescriptor.FieldDescriptor.Qualifier.Kind.MAP) {
            if (q.getMap() != FieldAccessDescriptor.FieldDescriptor.MapQualifier.ALL) {
              return null;
            }
          } else {
            return null;
          }
        }
        Integer id = fd.getFieldId();
        if (id == null || id < 0 || id >= current.getFieldCount()) {
          return null;
        }
        path.add(id);
        int[] arr = new int[path.size()];
        for (int i = 0; i < arr.length; i++) {
          arr[i] = path.get(i);
        }
        return arr;
      }
      if (nested.size() != 1) {
        return null;
      }
      Map.Entry<FieldAccessDescriptor.FieldDescriptor, FieldAccessDescriptor> entry =
          nested.entrySet().iterator().next();
      FieldAccessDescriptor.FieldDescriptor fd = entry.getKey();
      if (!fd.getQualifiers().isEmpty()) {
        return null;
      }
      Integer id = fd.getFieldId();
      if (id == null || id < 0 || id >= current.getFieldCount()) {
        return null;
      }
      FieldType ft = current.getField(id).getType();
      if (ft.getTypeName() != Schema.TypeName.ROW || ft.getRowSchema() == null) {
        return null;
      }
      path.add(id);
      current = ft.getRowSchema();
      cur = entry.getValue();
      if (cur.getAllFields()) {
        return null;
      }
    }
  }

  /** Evaluates a direct index path produced by {@link #tryResolveSingleFieldPath}. */
  @Internal
  public static @Nullable Object readFieldPath(@Nullable Row row, int[] path) {
    if (row == null) {
      return null;
    }
    Row current = row;
    int last = path.length - 1;
    for (int i = 0; i < last; i++) {
      Object next = current.getValue(path[i]);
      if (next == null) {
        return null;
      }
      current = (Row) next;
    }
    return current.getValue(path[last]);
  }

  /**
   * Given two schema that have matching types, return a nullable-widened schema.
   *
   * <p>The schemas must have matching types, except for field names which can differ. The returned
   * schema will contain the field names in the first schema. All field types will be nullable if
   * the corresponding field type is nullable in either of the input schemas.
   */
  public static Schema mergeWideningNullable(Schema schema1, Schema schema2) {
    if (schema1.getFieldCount() != schema2.getFieldCount()) {
      throw new IllegalArgumentException(
          "Cannot merge schemas with different numbers of fields. "
              + "schema1: "
              + schema1
              + " schema2: "
              + schema2);
    }
    Schema.Builder builder = Schema.builder();
    for (int i = 0; i < schema1.getFieldCount(); ++i) {
      String name = schema1.getField(i).getName();
      builder.addField(
          name, widenNullableTypes(schema1.getField(i).getType(), schema2.getField(i).getType()));
    }
    return builder.build();
  }

  static FieldType widenNullableTypes(FieldType fieldType1, FieldType fieldType2) {
    if (fieldType1.getTypeName() != fieldType2.getTypeName()) {
      throw new IllegalArgumentException(
          "Cannot merge two types: "
              + fieldType1.getTypeName()
              + " and "
              + fieldType2.getTypeName());
    }

    FieldType result;
    switch (fieldType1.getTypeName()) {
      case ROW:
        result =
            FieldType.row(
                mergeWideningNullable(fieldType1.getRowSchema(), fieldType2.getRowSchema()));
        break;
      case ARRAY:
        FieldType arrayElementType =
            widenNullableTypes(
                fieldType1.getCollectionElementType(), fieldType2.getCollectionElementType());
        result = FieldType.array(arrayElementType);
        break;
      case ITERABLE:
        FieldType iterableElementType =
            widenNullableTypes(
                fieldType1.getCollectionElementType(), fieldType2.getCollectionElementType());
        result = FieldType.iterable(iterableElementType);
        break;
      case MAP:
        FieldType keyType =
            widenNullableTypes(fieldType1.getMapKeyType(), fieldType2.getMapKeyType());
        FieldType valueType =
            widenNullableTypes(fieldType1.getMapValueType(), fieldType2.getMapValueType());
        result = FieldType.map(keyType, valueType);
        break;
      case LOGICAL_TYPE:
        if (!fieldType1
            .getLogicalType()
            .getIdentifier()
            .equals(fieldType2.getLogicalType().getIdentifier())) {
          throw new IllegalArgumentException(
              "Logical types don't match and cannot be merged: "
                  + fieldType1.getLogicalType().getIdentifier()
                  + ".v.s"
                  + fieldType2.getLogicalType().getIdentifier());
        }
        // fall through
      default:
        result = fieldType1;
    }
    return result.withNullable(fieldType1.getNullable() || fieldType2.getNullable());
  }

  /**
   * Returns the base type given a logical type and the input type.
   *
   * <p>This function can be used to handle logical types without knowing InputT or BaseT.
   */
  public static <InputT, BaseT> BaseT toLogicalBaseType(
      LogicalType<InputT, BaseT> logicalType, InputT inputType) {
    return logicalType.toBaseType(inputType);
  }

  /**
   * Returns the input type given a logical type and the base type.
   *
   * <p>This function can be used to handle logical types without knowing InputT or BaseT.
   */
  public static <BaseT, InputT> InputT toLogicalInputType(
      LogicalType<InputT, BaseT> logicalType, BaseT baseType) {
    return logicalType.toInputType(baseType);
  }

  public static String toPrettyString(Row row) {
    return toPrettyRowString(row, "");
  }

  public static String toPrettyString(Schema schema) {
    return toPrettySchemaString(schema, "");
  }

  static String toFieldTypeNameString(FieldType fieldType) {
    return fieldType.getTypeName()
        + (Boolean.TRUE.equals(fieldType.getNullable()) ? "" : " NOT NULL");
  }

  static String toPrettyFieldTypeString(Schema.FieldType fieldType, String prefix) {
    String nextPrefix = prefix + INDENT;
    switch (fieldType.getTypeName()) {
      case BYTE:
      case INT16:
      case INT32:
      case INT64:
      case DECIMAL:
      case FLOAT:
      case DOUBLE:
      case STRING:
      case DATETIME:
      case BOOLEAN:
      case BYTES:
        return "<" + toFieldTypeNameString(fieldType) + ">";
      case ARRAY:
      case ITERABLE:
        {
          StringBuilder sb = new StringBuilder();
          sb.append("<").append(toFieldTypeNameString(fieldType)).append("> {\n");
          sb.append(nextPrefix)
              .append("<element>: ")
              .append(
                  toPrettyFieldTypeString(
                      Objects.requireNonNull(fieldType.getCollectionElementType()), nextPrefix))
              .append("\n");
          sb.append(prefix).append("}");
          return sb.toString();
        }
      case MAP:
        {
          StringBuilder sb = new StringBuilder();
          sb.append("<").append(toFieldTypeNameString(fieldType)).append("> {\n");
          sb.append(nextPrefix)
              .append("<key>: ")
              .append(
                  toPrettyFieldTypeString(
                      Objects.requireNonNull(fieldType.getMapKeyType()), nextPrefix))
              .append(",\n");
          sb.append(nextPrefix)
              .append("<value>: ")
              .append(
                  toPrettyFieldTypeString(
                      Objects.requireNonNull(fieldType.getMapValueType()), nextPrefix))
              .append("\n");
          sb.append(prefix).append("}");
          return sb.toString();
        }
      case ROW:
        {
          return "<"
              + toFieldTypeNameString(fieldType)
              + "> "
              + toPrettySchemaString(Objects.requireNonNull(fieldType.getRowSchema()), prefix);
        }
      case LOGICAL_TYPE:
        {
          Schema.FieldType baseType =
              Objects.requireNonNull(fieldType.getLogicalType()).getBaseType();
          StringBuilder sb = new StringBuilder();
          sb.append("<")
              .append(toFieldTypeNameString(fieldType))
              .append("(")
              .append(fieldType.getLogicalType().getIdentifier())
              .append(")> {\n");
          sb.append(nextPrefix)
              .append("<base>: ")
              .append(toPrettyFieldTypeString(baseType, nextPrefix))
              .append("\n");
          sb.append(prefix).append("}");
          return sb.toString();
        }
      default:
        throw new UnsupportedOperationException(fieldType.getTypeName() + " is not supported");
    }
  }

  static String toPrettyOptionsString(Schema.Options options, String prefix) {
    String nextPrefix = prefix + INDENT;
    StringBuilder sb = new StringBuilder();
    sb.append("{\n");
    for (String optionName : options.getOptionNames()) {
      sb.append(nextPrefix)
          .append(optionName)
          .append(" = ")
          .append(
              toPrettyFieldValueString(
                  options.getType(optionName), options.getValue(optionName), nextPrefix))
          .append("\n");
    }
    sb.append(prefix).append("}");
    return sb.toString();
  }

  static String toPrettyFieldValueString(Schema.FieldType fieldType, Object value, String prefix) {
    if (value == null) {
      // toPrettyRowString drops a row's own null fields, but a null nested inside an array, an
      // iterable, a map or a row has a position and has to be rendered. The numeric and boolean
      // branches below already render one as "null" via Objects.toString, so do the same for the
      // remaining types rather than dereferencing the value.
      return "null";
    }
    String nextPrefix = prefix + INDENT;
    switch (fieldType.getTypeName()) {
      case BYTE:
      case INT16:
      case INT32:
      case INT64:
      case DECIMAL:
      case FLOAT:
      case DOUBLE:
      case DATETIME:
      case BOOLEAN:
        return Objects.toString(value);
      case STRING:
        {
          String string = (String) value;
          return "\"" + string.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
        }
      case BYTES:
        {
          byte[] bytes = (byte[]) value;
          return Arrays.toString(bytes);
        }
      case ARRAY:
      case ITERABLE:
        {
          // An ITERABLE field declares an Iterable, and an ARRAY value need not be a List
          // either, so require only what is actually iterated below. This is reached from
          // Row#toString, where refusing to render one field takes out logging and debugger
          // output for the entire row.
          if (!(value instanceof Iterable)) {
            throw new IllegalArgumentException(
                String.format(
                    "value type is '%s' for field type '%s'",
                    value.getClass(), fieldType.getTypeName()));
          }
          FieldType elementType = Objects.requireNonNull(fieldType.getCollectionElementType());

          @SuppressWarnings("unchecked")
          Iterable<Object> elements = (Iterable<Object>) value;

          StringBuilder sb = new StringBuilder();
          sb.append("[\n");
          boolean empty = true;
          for (Object element : elements) {
            if (!empty) {
              sb.append(",\n");
            }
            sb.append(nextPrefix)
                .append(toPrettyFieldValueString(elementType, element, nextPrefix));
            empty = false;
          }
          if (empty) {
            return "[]";
          }
          sb.append("\n").append(prefix).append("]");
          return sb.toString();
        }
      case MAP:
        {
          if (!(value instanceof Map)) {
            throw new IllegalArgumentException(
                String.format(
                    "value type is '%s' for field type '%s'",
                    value.getClass(), fieldType.getTypeName()));
          }

          FieldType keyType = Objects.requireNonNull(fieldType.getMapKeyType());
          FieldType valueType = Objects.requireNonNull(fieldType.getMapValueType());

          @SuppressWarnings("unchecked")
          Map<Object, Object> map = (Map<Object, Object>) value;
          if (map.isEmpty()) {
            return "{}";
          }

          StringBuilder sb = new StringBuilder();
          sb.append("{\n");
          int size = map.size();
          int index = 0;
          for (Map.Entry<Object, Object> entry : map.entrySet()) {
            sb.append(nextPrefix)
                .append(toPrettyFieldValueString(keyType, entry.getKey(), nextPrefix))
                .append(": ")
                .append(toPrettyFieldValueString(valueType, entry.getValue(), nextPrefix));
            if (index++ < size - 1) {
              sb.append(",\n");
            } else {
              sb.append("\n");
            }
          }
          sb.append(prefix).append("}");
          return sb.toString();
        }
      case ROW:
        {
          return toPrettyRowString((Row) value, prefix);
        }
      case LOGICAL_TYPE:
        {
          @SuppressWarnings("unchecked")
          Schema.LogicalType<Object, Object> logicalType =
              (Schema.LogicalType<Object, Object>)
                  Objects.requireNonNull(fieldType.getLogicalType());
          Schema.FieldType baseType = logicalType.getBaseType();
          Object baseValue = logicalType.toBaseType(value);
          return toPrettyFieldValueString(baseType, baseValue, prefix);
        }
      default:
        throw new UnsupportedOperationException(fieldType.getTypeName() + " is not supported");
    }
  }

  static String toPrettySchemaString(Schema schema, String prefix) {
    String nextPrefix = prefix + INDENT;
    StringBuilder sb = new StringBuilder();
    sb.append("{\n");
    for (Schema.Field field : schema.getFields()) {
      sb.append(nextPrefix)
          .append(field.getName())
          .append(": ")
          .append(toPrettyFieldTypeString(field.getType(), nextPrefix));
      if (field.getOptions().hasOptions()) {
        sb.append(", fieldOptions = ")
            .append(toPrettyOptionsString(field.getOptions(), nextPrefix));
      }
      sb.append("\n");
    }
    sb.append(prefix).append("}");
    if (schema.getOptions().hasOptions()) {
      sb.append(", schemaOptions = ").append(toPrettyOptionsString(schema.getOptions(), prefix));
    }
    if (schema.getUUID() != null) {
      sb.append(", schemaUUID = ").append(schema.getUUID());
    }
    return sb.toString();
  }

  static String toPrettyRowString(Row row, String prefix) {
    Schema schema = row.getSchema();
    int fieldCount = Math.min(row.getFieldCount(), schema.getFieldCount());
    @Nullable String nextPrefix = null;
    @Nullable StringBuilder sb = null;
    for (int i = 0; i < fieldCount; i++) {
      @Nullable Object fieldValue = row.getValue(i);
      if (fieldValue == null) {
        continue;
      }
      Schema.Field field = schema.getField(i);
      if (sb == null) {
        nextPrefix = prefix + INDENT;
        int remainingFields = fieldCount - i;
        sb = new StringBuilder(Math.min(4096, Math.max(32, remainingFields * 24 + 4)));
        sb.append("{\n");
      } else {
        sb.append(",\n");
      }
      sb.append(nextPrefix)
          .append(field.getName())
          .append(": ")
          .append(toPrettyFieldValueString(field.getType(), fieldValue, nextPrefix));
    }
    if (sb == null) {
      return "{}";
    }
    sb.append('\n').append(prefix).append('}');
    return sb.toString();
  }
}
