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
package org.apache.beam.sdk.schemas.transforms;

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor;
import org.apache.beam.sdk.schemas.FieldAccessDescriptor.FieldDescriptor.Qualifier;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.TypeName;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A transform to drop fields from a schema.
 *
 * <p>This transform acts as the inverse of the {@link Select} transform. A list of fields to drop
 * is specified, and all fields in the schema that are not specified are selected. For example:
 *
 * <pre>{@code @DefaultSchema(JavaFieldSchema.class)
 * public class UserEvent {
 *   public String userId;
 *   public String eventId;
 *   public int eventType;
 *   public Location location;
 * }}</pre>
 *
 * <pre>{@code @DefaultSchema(JavaFieldSchema.class)
 * public class Location {
 *   public double latitude;
 *   public double longtitude;
 * }
 *
 * PCollection<UserEvent> events = readUserEvents();
 * // Drop the location field.
 * PCollection<Row> noLocation = events.apply(DropFields.fields("location"));
 * // Drop the latitude field.
 * PCollection<Row> noLatitude = events.apply(DropFields.fields("location.latitude"));
 * }</pre>
 */
@SuppressWarnings({
  "nullness" // TODO(https://github.com/apache/beam/issues/20497)
})
public class DropFields {
  public static <T> Inner<T> fields(String... fields) {
    return fields(FieldAccessDescriptor.withFieldNames(fields));
  }

  public static <T> Inner<T> fields(Integer... fieldIds) {
    return fields(FieldAccessDescriptor.withFieldIds(fieldIds));
  }

  public static <T> Inner<T> fields(FieldAccessDescriptor fieldsToDrop) {
    return new Inner<>(fieldsToDrop);
  }

  /** Implementation class for DropFields. */
  public static class Inner<T> extends PTransform<PCollection<T>, PCollection<Row>> {
    private final FieldAccessDescriptor fieldsToDrop;

    private Inner(FieldAccessDescriptor fieldsToDrop) {
      this.fieldsToDrop = fieldsToDrop;
    }

    @Override
    public PCollection<Row> expand(PCollection<T> input) {
      Schema inputSchema = input.getSchema();
      FieldAccessDescriptor resolved = fieldsToDrop.resolve(inputSchema);
      Schema outputSchema = dropFields(inputSchema, resolved);

      return input
          .apply(ParDo.of(new DropFieldsDoFn<>(resolved, outputSchema)))
          .setRowSchema(outputSchema);
    }
  }

  private static class DropFieldsDoFn<T> extends DoFn<T, Row> {
    private final FieldAccessDescriptor fieldsToDrop;
    private final Schema outputSchema;

    @SuppressWarnings("unused")
    @FieldAccess("allFields")
    final FieldAccessDescriptor fieldAccess = FieldAccessDescriptor.withAllFields();

    DropFieldsDoFn(FieldAccessDescriptor fieldsToDrop, Schema outputSchema) {
      this.fieldsToDrop = fieldsToDrop;
      this.outputSchema = outputSchema;
    }

    @ProcessElement
    public void process(@FieldAccess("allFields") @Element Row row, OutputReceiver<Row> o) {
      o.output(dropFields(row, outputSchema, fieldsToDrop));
    }
  }

  /**
   * Returns the schema with the given fields removed. Rows that only have some of their fields
   * dropped keep their position and nesting in the schema.
   */
  private static Schema dropFields(Schema schema, FieldAccessDescriptor fieldsToDrop) {
    Map<Integer, FieldDescriptor> nestedFieldsToDrop = nestedFieldsById(fieldsToDrop);
    Schema.Builder builder = Schema.builder().setOptions(schema.getOptions());
    for (int i = 0; i < schema.getFieldCount(); ++i) {
      if (fieldsToDrop.fieldIdsAccessed().contains(i)) {
        continue;
      }
      Field field = schema.getField(i);
      FieldDescriptor nestedField = nestedFieldsToDrop.get(i);
      if (nestedField != null) {
        field =
            field.withType(
                dropFields(
                    field.getType(),
                    nestedField.getQualifiers(),
                    0,
                    fieldsToDrop.getNestedFieldsAccessed().get(nestedField)));
      }
      builder.addField(field);
    }
    return builder.build();
  }

  private static FieldType dropFields(
      FieldType fieldType,
      List<Qualifier> qualifiers,
      int qualifierIndex,
      FieldAccessDescriptor fieldsToDrop) {
    FieldType newType;
    if (qualifierIndex == qualifiers.size()) {
      checkArgument(
          fieldType.getTypeName().isCompositeType(),
          "Cannot drop subfields of a field of type %s",
          fieldType);
      newType = FieldType.row(dropFields(fieldType.getRowSchema(), fieldsToDrop));
    } else {
      switch (qualifiers.get(qualifierIndex).getKind()) {
        case LIST:
          FieldType elementType =
              dropFields(
                  fieldType.getCollectionElementType(),
                  qualifiers,
                  qualifierIndex + 1,
                  fieldsToDrop);
          newType =
              fieldType.getTypeName() == TypeName.ITERABLE
                  ? FieldType.iterable(elementType)
                  : FieldType.array(elementType);
          break;
        case MAP:
          newType =
              FieldType.map(
                  fieldType.getMapKeyType(),
                  dropFields(
                      fieldType.getMapValueType(), qualifiers, qualifierIndex + 1, fieldsToDrop));
          break;
        default:
          throw new IllegalArgumentException(
              "Unexpected qualifier " + qualifiers.get(qualifierIndex).getKind());
      }
    }
    return newType.withNullable(fieldType.getNullable()).withMetadata(fieldType.getAllMetadata());
  }

  /** Returns the row with the given fields removed, matching {@code outputSchema}. */
  private static @Nullable Row dropFields(
      @Nullable Row row, Schema outputSchema, FieldAccessDescriptor fieldsToDrop) {
    if (row == null) {
      return null;
    }
    Map<Integer, FieldDescriptor> nestedFieldsToDrop = nestedFieldsById(fieldsToDrop);
    List<@Nullable Object> values = new ArrayList<>(outputSchema.getFieldCount());
    int outputFieldIndex = 0;
    for (int i = 0; i < row.getFieldCount(); ++i) {
      if (fieldsToDrop.fieldIdsAccessed().contains(i)) {
        continue;
      }
      Object value = row.getValue(i);
      FieldDescriptor nestedField = nestedFieldsToDrop.get(i);
      if (nestedField != null) {
        value =
            dropFields(
                value,
                outputSchema.getField(outputFieldIndex).getType(),
                nestedField.getQualifiers(),
                0,
                fieldsToDrop.getNestedFieldsAccessed().get(nestedField));
      }
      values.add(value);
      ++outputFieldIndex;
    }
    return Row.withSchema(outputSchema).addValues(values).build();
  }

  private static @Nullable Object dropFields(
      @Nullable Object value,
      FieldType outputType,
      List<Qualifier> qualifiers,
      int qualifierIndex,
      FieldAccessDescriptor fieldsToDrop) {
    if (value == null) {
      return null;
    }
    if (qualifierIndex == qualifiers.size()) {
      return dropFields((Row) value, outputType.getRowSchema(), fieldsToDrop);
    }
    switch (qualifiers.get(qualifierIndex).getKind()) {
      case LIST:
        List<@Nullable Object> list = new ArrayList<>();
        for (Object element : (Iterable<?>) value) {
          list.add(
              dropFields(
                  element,
                  outputType.getCollectionElementType(),
                  qualifiers,
                  qualifierIndex + 1,
                  fieldsToDrop));
        }
        return list;
      case MAP:
        Map<Object, @Nullable Object> map = new HashMap<>();
        for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
          map.put(
              entry.getKey(),
              dropFields(
                  entry.getValue(),
                  outputType.getMapValueType(),
                  qualifiers,
                  qualifierIndex + 1,
                  fieldsToDrop));
        }
        return map;
      default:
        throw new IllegalArgumentException(
            "Unexpected qualifier " + qualifiers.get(qualifierIndex).getKind());
    }
  }

  private static Map<Integer, FieldDescriptor> nestedFieldsById(
      FieldAccessDescriptor fieldsToDrop) {
    return fieldsToDrop.getNestedFieldsAccessed().keySet().stream()
        .collect(Collectors.toMap(FieldDescriptor::getFieldId, f -> f));
  }
}
