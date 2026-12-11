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
package org.apache.beam.sdk.extensions.arrow;

import static com.google.common.base.Preconditions.checkArgument;

import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.util.Text;
import org.apache.beam.sdk.schemas.Factory;
import org.apache.beam.sdk.schemas.FieldValueGetter;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.Field;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.logicaltypes.FixedBytes;
import org.apache.beam.sdk.schemas.logicaltypes.Timestamp;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;

/**
 * Utilities to create {@link Iterable}s of Beam {@link Row} instances backed by Arrow record
 * batches.
 */
public class ArrowConversion {

  /** Get Arrow Field from Beam Field. */
  private static org.apache.arrow.vector.types.pojo.Field toArrowField(Field field) {
    FieldType beamFieldType = field.getType();
    ArrowType arrowType;
    // TODO: Support aggregate and logical Beam field types.
    switch (beamFieldType.getTypeName()) {
      case BYTE:
        arrowType = new ArrowType.Int(8, true);
        break;
      case INT16:
        arrowType = new ArrowType.Int(16, true);
        break;
      case INT32:
        arrowType = new ArrowType.Int(32, true);
        break;
      case INT64:
        arrowType = new ArrowType.Int(64, true);
        break;
      case FLOAT:
        arrowType = new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
        break;
      case DOUBLE:
        arrowType = new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
        break;
      case STRING:
        arrowType = ArrowType.Utf8.INSTANCE;
        break;
      case BOOLEAN:
        arrowType = ArrowType.Bool.INSTANCE;
        break;
      case BYTES:
        arrowType = ArrowType.Binary.INSTANCE;
        break;
      case DATETIME:
        arrowType = new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC");
        break;
      default:
        throw new IllegalArgumentException(
            String.format(
                "Arrow schema conversion does not support Beam type '%s' for field '%s'.",
                beamFieldType.getTypeName(), field.getName()));
    }

    org.apache.arrow.vector.types.pojo.FieldType arrowFieldType =
        beamFieldType.getNullable()
            ? org.apache.arrow.vector.types.pojo.FieldType.nullable(arrowType)
            : org.apache.arrow.vector.types.pojo.FieldType.notNullable(arrowType);
    return new org.apache.arrow.vector.types.pojo.Field(
        field.getName(), arrowFieldType, Collections.emptyList());
  }

  /** Get Beam Field from Arrow Field. */
  private static Field toBeamField(org.apache.arrow.vector.types.pojo.Field field) {
    FieldType beamFieldType = toFieldType(field.getFieldType(), field.getChildren());
    return Field.of(field.getName(), beamFieldType);
  }

  /** Converts Arrow FieldType to Beam FieldType. */
  private static FieldType toFieldType(
      org.apache.arrow.vector.types.pojo.FieldType arrowFieldType,
      List<org.apache.arrow.vector.types.pojo.Field> childrenFields) {
    FieldType fieldType =
        arrowFieldType
            .getType()
            .accept(
                new ArrowType.ArrowTypeVisitor<FieldType>() {
                  @Override
                  public FieldType visit(ArrowType.Null type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.Struct type) {
                    return FieldType.row(ArrowSchemaTranslator.toBeamSchema(childrenFields));
                  }

                  @Override
                  public FieldType visit(ArrowType.List type) {
                    checkArgument(
                        childrenFields.size() == 1,
                        "Encountered "
                            + childrenFields.size()
                            + " child fields for list type, expected 1");
                    return FieldType.array(toBeamField(childrenFields.get(0)).getType());
                  }

                  @Override
                  public FieldType visit(ArrowType.FixedSizeList type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.Union type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.Map type) {
                    checkArgument(
                        childrenFields.size() == 2,
                        "Encountered "
                            + childrenFields.size()
                            + " child fields for map type, expected 2");
                    return FieldType.map(
                        toBeamField(childrenFields.get(0)).getType(),
                        toBeamField(childrenFields.get(1)).getType());
                  }

                  @Override
                  public FieldType visit(ArrowType.Int type) {
                    if (!type.getIsSigned()) {
                      throw new IllegalArgumentException("Unsigned integers are not supported.");
                    }
                    switch (type.getBitWidth()) {
                      case 8:
                        return FieldType.BYTE;
                      case 16:
                        return FieldType.INT16;
                      case 32:
                        return FieldType.INT32;
                      case 64:
                        return FieldType.INT64;
                      default:
                        throw new IllegalArgumentException(
                            "Unsupported integer bit width: " + type.getBitWidth());
                    }
                  }

                  @Override
                  public FieldType visit(ArrowType.FloatingPoint type) {
                    switch (type.getPrecision()) {
                      case SINGLE:
                        return FieldType.FLOAT;
                      case DOUBLE:
                        return FieldType.DOUBLE;
                      default:
                        throw new IllegalArgumentException(
                            "Unsupported floating-point precision: " + type.getPrecision().name());
                    }
                  }

                  @Override
                  public FieldType visit(ArrowType.Utf8 type) {
                    return FieldType.STRING;
                  }

                  @Override
                  public FieldType visit(ArrowType.Utf8View type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.Binary type) {
                    return FieldType.BYTES;
                  }

                  @Override
                  public FieldType visit(ArrowType.BinaryView type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.FixedSizeBinary type) {
                    return FieldType.logicalType(FixedBytes.of(type.getByteWidth()));
                  }

                  @Override
                  public FieldType visit(ArrowType.Bool type) {
                    return FieldType.BOOLEAN;
                  }

                  @Override
                  public FieldType visit(ArrowType.Decimal type) {
                    // FieldType.DECIMAL isn't perfect here since arrow decimal has a
                    // scale/precision fixed by the schema, but FieldType.DECIMAL uses a BigDecimal,
                    // whose precision/scale can change from row to row.
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.Date type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.Time type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.Timestamp type) {
                    if (type.getUnit() == TimeUnit.MILLISECOND
                        || type.getUnit() == TimeUnit.MICROSECOND) {
                      return FieldType.DATETIME;
                    } else if (type.getUnit() == TimeUnit.NANOSECOND) {
                      return FieldType.logicalType(Timestamp.NANOS);
                    } else {
                      throw new IllegalArgumentException(
                          "Unsupported timestamp unit: " + type.getUnit().name());
                    }
                  }

                  @Override
                  public FieldType visit(ArrowType.Interval type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.Duration type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.ListView type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.LargeBinary type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.LargeUtf8 type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }

                  @Override
                  public FieldType visit(ArrowType.LargeList type) {
                    throw new IllegalArgumentException(
                        "Type \'" + type.toString() + "\' not supported.");
                  }
                });
    return fieldType.withNullable(arrowFieldType.isNullable());
  }

  /**
   * Returns a {@link RecordBatchRowIterator} backed by the Arrow record batch stored in {@code
   * vectorSchemaRoot}.
   *
   * <p>Note this is a lazy interface. The data in the underlying Arrow buffer is not read until a
   * field of one of the returned {@link Row}s is accessed.
   */
  public static RecordBatchRowIterator rowsFromRecordBatch(
      Schema schema, VectorSchemaRoot vectorSchemaRoot) {
    return new RecordBatchRowIterator(schema, vectorSchemaRoot);
  }

  /**
   * Loads a serialized Arrow IPC {@link ArrowRecordBatch} into a reusable {@link VectorSchemaRoot}
   * using an existing {@link VectorLoader} and {@link RootAllocator}.
   */
  public static void loadSerializedRecordBatch(
      VectorSchemaRoot vectorRoot,
      VectorLoader vectorLoader,
      InputStream inputStream,
      RootAllocator allocator)
      throws IOException {
    vectorRoot.clear();
    try (ReadChannel read = new ReadChannel(Channels.newChannel(inputStream));
        ArrowRecordBatch arrowMessage = MessageSerializer.deserializeRecordBatch(read, allocator)) {
      if (arrowMessage == null) {
        throw new IOException("Failed to deserialize ArrowRecordBatch from empty stream");
      }
      vectorLoader.load(arrowMessage);
    } catch (Throwable t) {
      vectorRoot.clear();
      throw t;
    }
  }

  @SuppressWarnings("nullness")
  public static RecordBatchRowIterator rowsFromSerializedRecordBatch(
      org.apache.arrow.vector.types.pojo.Schema arrowSchema,
      InputStream inputStream,
      RootAllocator allocator)
      throws IOException {
    VectorSchemaRoot vectorRoot = VectorSchemaRoot.create(arrowSchema, allocator);
    try {
      VectorLoader vectorLoader = new VectorLoader(vectorRoot);
      loadSerializedRecordBatch(vectorRoot, vectorLoader, inputStream, allocator);
      return rowsFromRecordBatch(ArrowSchemaTranslator.toBeamSchema(arrowSchema), vectorRoot);
    } catch (Throwable t) {
      vectorRoot.close();
      throw t;
    }
  }

  public static org.apache.arrow.vector.types.pojo.Schema arrowSchemaFromInput(InputStream input)
      throws IOException {
    ReadChannel readChannel = new ReadChannel(Channels.newChannel(input));
    return MessageSerializer.deserializeSchema(readChannel);
  }

  @SuppressWarnings("rawtypes")
  public static class RecordBatchRowIterator implements Iterator<Row>, AutoCloseable {
    private static final ArrowValueConverterVisitor valueConverterVisitor =
        new ArrowValueConverterVisitor();
    private static final TypeDescriptor<Integer> INTEGER_TYPE_DESCRIPTOR =
        TypeDescriptor.of(Integer.class);
    private final Schema schema;
    private final VectorSchemaRoot vectorSchemaRoot;
    private final List<FieldValueGetter<Integer, Object>> resolvedGetters;
    private int currRowIndex;

    private static class FieldVectorListValueGetterFactory
        implements Factory<List<FieldValueGetter<Integer, Object>>> {
      private final List<FieldVector> fieldVectors;

      static FieldVectorListValueGetterFactory of(List<FieldVector> fieldVectors) {
        return new FieldVectorListValueGetterFactory(fieldVectors);
      }

      private FieldVectorListValueGetterFactory(List<FieldVector> fieldVectors) {
        this.fieldVectors = fieldVectors;
      }

      @Override
      public List<FieldValueGetter<Integer, Object>> create(
          TypeDescriptor<?> typeDescriptor, Schema schema) {
        List<FieldValueGetter<Integer, Object>> getters = new ArrayList<>(this.fieldVectors.size());
        for (FieldVector fieldVector : this.fieldVectors) {
          final String fieldName = fieldVector.getField().getName();
          if (fieldVector instanceof VarCharVector) {
            final VarCharVector vec = (VarCharVector) fieldVector;
            getters.add(
                new FieldValueGetter<Integer, Object>() {
                  @Nullable
                  @Override
                  public Object get(Integer rowIndex) {
                    int idx = rowIndex;
                    if (vec.isNull(idx)) {
                      return null;
                    }
                    return new String(vec.get(idx), StandardCharsets.UTF_8);
                  }

                  @Override
                  public String name() {
                    return fieldName;
                  }
                });
            continue;
          } else if (fieldVector instanceof BigIntVector) {
            final BigIntVector vec = (BigIntVector) fieldVector;
            getters.add(
                new FieldValueGetter<Integer, Object>() {
                  @Nullable
                  @Override
                  public Object get(Integer rowIndex) {
                    int idx = rowIndex;
                    return vec.isNull(idx) ? null : vec.get(idx);
                  }

                  @Override
                  public String name() {
                    return fieldName;
                  }
                });
            continue;
          } else if (fieldVector instanceof Float8Vector) {
            final Float8Vector vec = (Float8Vector) fieldVector;
            getters.add(
                new FieldValueGetter<Integer, Object>() {
                  @Nullable
                  @Override
                  public Object get(Integer rowIndex) {
                    int idx = rowIndex;
                    return vec.isNull(idx) ? null : vec.get(idx);
                  }

                  @Override
                  public String name() {
                    return fieldName;
                  }
                });
            continue;
          } else if (fieldVector instanceof IntVector) {
            final IntVector vec = (IntVector) fieldVector;
            getters.add(
                new FieldValueGetter<Integer, Object>() {
                  @Nullable
                  @Override
                  public Object get(Integer rowIndex) {
                    int idx = rowIndex;
                    return vec.isNull(idx) ? null : vec.get(idx);
                  }

                  @Override
                  public String name() {
                    return fieldName;
                  }
                });
            continue;
          } else if (fieldVector instanceof Float4Vector) {
            final Float4Vector vec = (Float4Vector) fieldVector;
            getters.add(
                new FieldValueGetter<Integer, Object>() {
                  @Nullable
                  @Override
                  public Object get(Integer rowIndex) {
                    int idx = rowIndex;
                    return vec.isNull(idx) ? null : vec.get(idx);
                  }

                  @Override
                  public String name() {
                    return fieldName;
                  }
                });
            continue;
          } else if (fieldVector instanceof BitVector) {
            final BitVector vec = (BitVector) fieldVector;
            getters.add(
                new FieldValueGetter<Integer, Object>() {
                  @Nullable
                  @Override
                  public Object get(Integer rowIndex) {
                    int idx = rowIndex;
                    return vec.isNull(idx) ? null : (vec.get(idx) != 0);
                  }

                  @Override
                  public String name() {
                    return fieldName;
                  }
                });
            continue;
          } else if (fieldVector instanceof VarBinaryVector) {
            final VarBinaryVector vec = (VarBinaryVector) fieldVector;
            getters.add(
                new FieldValueGetter<Integer, Object>() {
                  @Nullable
                  @Override
                  public Object get(Integer rowIndex) {
                    int idx = rowIndex;
                    return vec.isNull(idx) ? null : vec.get(idx);
                  }

                  @Override
                  public String name() {
                    return fieldName;
                  }
                });
            continue;
          }
          Optional<Function<Object, Object>> optionalValue =
              fieldVector.getField().getFieldType().getType().accept(valueConverterVisitor);
          if (!optionalValue.isPresent()) {
            getters.add(
                new FieldValueGetter<Integer, Object>() {
                  @Nullable
                  @Override
                  public Object get(Integer rowIndex) {
                    return fieldVector.getObject(rowIndex);
                  }

                  @Override
                  public String name() {
                    return fieldName;
                  }
                });
          } else {
            Function<Object, Object> conversionFunction = optionalValue.get();
            getters.add(
                new FieldValueGetter<Integer, Object>() {
                  @Nullable
                  @Override
                  public Object get(Integer rowIndex) {
                    Object value = fieldVector.getObject(rowIndex);
                    if (value == null) {
                      return null;
                    }

                    return conversionFunction.apply(value);
                  }

                  @Override
                  public String name() {
                    return fieldName;
                  }
                });
          }
        }
        return getters;
      }
    }

    // TODO: Consider using ByteBuddyUtils.TypeConversion for this
    private static class ArrowValueConverterVisitor
        implements ArrowType.ArrowTypeVisitor<Optional<Function<Object, Object>>> {
      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Null type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Struct type) {
        // TODO: code to create a row.
        return Optional.empty();
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.List type) {
        return Optional.empty();
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.FixedSizeList type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Union type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Map type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Duration type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.ListView listView) {
        return Optional.empty();
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Int type) {
        return Optional.empty();
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.FloatingPoint type) {
        return Optional.empty();
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Utf8 type) {
        return Optional.of((Object text) -> ((Text) text).toString());
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Utf8View utf8View) {
        return Optional.empty();
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Binary type) {
        return Optional.empty();
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.BinaryView binaryView) {
        return Optional.empty();
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.FixedSizeBinary type) {
        return Optional.empty();
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Bool type) {
        return Optional.empty();
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Decimal type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Date type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Time type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Timestamp type) {
        // Arrow timestamp semantics:
        // - With timezone: epoch is always UTC, timezone is display metadata
        // - Without timezone: epoch is in an unknown timezone ("naive" wall-clock time)
        DateTimeZone tz;
        try {
          tz = DateTimeZone.forID(type.getTimezone());
        } catch (Exception e) {
          throw new IllegalArgumentException(
              "Encountered unrecognized Timezone: " + type.getTimezone());
        }

        return Optional.of(
            epoch -> {
              switch (type.getUnit()) {
                case MILLISECOND:
                  return new DateTime((long) epoch, tz);
                case MICROSECOND:
                  return new DateTime(Math.floorDiv((long) epoch, 1000L), tz);
                case NANOSECOND:
                  long seconds = Math.floorDiv((long) epoch, 1_000_000_000L);
                  long nanoAdjustment = Math.floorMod((long) epoch, 1_000_000_000L);
                  return java.time.Instant.ofEpochSecond(seconds, nanoAdjustment);
                default:
                  throw new AssertionError("Encountered unrecognized TimeUnit: " + type.getUnit());
              }
            });
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.Interval type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.LargeBinary type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.LargeUtf8 type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }

      @Override
      public Optional<Function<Object, Object>> visit(ArrowType.LargeList type) {
        throw new IllegalArgumentException("Type \'" + type.toString() + "\' not supported.");
      }
    }

    private RecordBatchRowIterator(Schema schema, VectorSchemaRoot vectorSchemaRoot) {
      this.schema = schema;
      this.vectorSchemaRoot = vectorSchemaRoot;
      this.resolvedGetters =
          FieldVectorListValueGetterFactory.of(vectorSchemaRoot.getFieldVectors())
              .create(INTEGER_TYPE_DESCRIPTOR, schema);
      this.currRowIndex = 0;
    }

    /**
     * Resets iteration back to row 0 after reloading the underlying {@link VectorSchemaRoot}.
     * Callers must consume all previously returned lazy {@link Row} instances before reloading the
     * {@link VectorSchemaRoot}.
     */
    public void reset() {
      this.currRowIndex = 0;
    }

    @Override
    public void close() {
      this.vectorSchemaRoot.close();
    }

    @Override
    public boolean hasNext() {
      return currRowIndex < vectorSchemaRoot.getRowCount();
    }

    @Override
    public Row next() {
      if (!hasNext()) {
        throw new IllegalStateException("There are no more Rows.");
      }
      int rowIdx = this.currRowIndex++;
      return Row.withFieldValueGetters(schema, resolvedGetters, rowIdx, INTEGER_TYPE_DESCRIPTOR);
    }
  }

  private ArrowConversion() {}

  /** Converts Arrow schema to Beam row schema. */
  public static class ArrowSchemaTranslator {

    /** Converts a supported Beam row schema to an Arrow schema. */
    public static org.apache.arrow.vector.types.pojo.Schema toArrowSchema(Schema schema) {
      return new org.apache.arrow.vector.types.pojo.Schema(
          schema.getFields().stream()
              .map(ArrowConversion::toArrowField)
              .collect(Collectors.toList()));
    }

    public static Schema toBeamSchema(org.apache.arrow.vector.types.pojo.Schema schema) {
      return toBeamSchema(schema.getFields());
    }

    public static Schema toBeamSchema(List<org.apache.arrow.vector.types.pojo.Field> fields) {
      Schema.Builder builder = Schema.builder();
      for (org.apache.arrow.vector.types.pojo.Field field : fields) {
        Field beamField = toBeamField(field);
        builder.addField(beamField);
      }
      return builder.build();
    }
  }
}
