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
package org.apache.beam.sdk.io.gcp.bigquery;

import static java.util.Arrays.asList;
import static org.apache.beam.sdk.io.gcp.bigquery.BigQueryIOStorageReadTest.field;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.cloud.bigquery.storage.v1.ArrowRecordBatch;
import com.google.cloud.bigquery.storage.v1.ArrowSchema;
import com.google.cloud.bigquery.storage.v1.AvroSchema;
import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import com.google.protobuf.ByteString;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.avro.generic.GenericRecord;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class BigQueryStorageReaderTest {

  private static final org.apache.arrow.vector.types.pojo.Schema ARROW_SCHEMA =
      new org.apache.arrow.vector.types.pojo.Schema(
          asList(
              field("name", new ArrowType.Utf8()), field("number", new ArrowType.Int(64, true))));
  private static final ReadSession ARROW_READ_SESSION =
      ReadSession.newBuilder()
          .setName("readSession")
          .setArrowSchema(
              ArrowSchema.newBuilder()
                  .setSerializedSchema(serializeArrowSchema(ARROW_SCHEMA))
                  .build())
          .build();
  private static final String AVRO_SCHEMA_STRING =
      "{\"namespace\": \"example.avro\",\n"
          + " \"type\": \"record\",\n"
          + " \"name\": \"RowRecord\",\n"
          + " \"fields\": [\n"
          + "     {\"name\": \"name\", \"type\": \"string\"},\n"
          + "     {\"name\": \"number\", \"type\": \"long\"}\n"
          + " ]\n"
          + "}";
  private static final ReadSession AVRO_READ_SESSION =
      ReadSession.newBuilder()
          .setName("readSession")
          .setAvroSchema(AvroSchema.newBuilder().setSchema(AVRO_SCHEMA_STRING))
          .build();

  @Test
  public void bigQueryStorageReaderFactory_arrowReader() throws Exception {
    BigQueryStorageReader reader = BigQueryStorageReaderFactory.getReader(ARROW_READ_SESSION);
    assertThat(reader, instanceOf(BigQueryStorageArrowReader.class));
  }

  @Test
  public void bigQueryStorageReaderFactory_avroReader() throws Exception {
    BigQueryStorageReader reader = BigQueryStorageReaderFactory.getReader(AVRO_READ_SESSION);
    assertThat(reader, instanceOf(BigQueryStorageAvroReader.class));
  }

  @Test
  public void arrowReaderReusesBuffersAcrossMultipleBatchesAndClosesCleanly() throws Exception {
    org.apache.arrow.vector.types.pojo.Schema nullableSchema =
        new org.apache.arrow.vector.types.pojo.Schema(
            asList(
                org.apache.arrow.vector.types.pojo.Field.nullable("name", new ArrowType.Utf8()),
                org.apache.arrow.vector.types.pojo.Field.nullable(
                    "number", new ArrowType.Int(64, true)),
                org.apache.arrow.vector.types.pojo.Field.nullable(
                    "int32_val", new ArrowType.Int(32, true)),
                org.apache.arrow.vector.types.pojo.Field.nullable(
                    "float32_val", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
                org.apache.arrow.vector.types.pojo.Field.nullable(
                    "float64_val", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
                org.apache.arrow.vector.types.pojo.Field.nullable("bool_val", new ArrowType.Bool()),
                org.apache.arrow.vector.types.pojo.Field.nullable(
                    "bytes_val", new ArrowType.Binary())));
    ReadSession nullableSession =
        ReadSession.newBuilder()
            .setName("readSession")
            .setArrowSchema(
                ArrowSchema.newBuilder()
                    .setSerializedSchema(serializeArrowSchema(nullableSchema))
                    .build())
            .build();
    try (BigQueryStorageArrowReader reader = new BigQueryStorageArrowReader(nullableSession)) {
      assertTrue(reader.readyForNextReadResponse());

      for (int batch = 0; batch < 5; batch++) {
        byte[] expectedBytes = ("bin-" + batch).getBytes(StandardCharsets.UTF_8);
        ReadRowsResponse response =
            ReadRowsResponse.newBuilder()
                .setArrowRecordBatch(
                    ArrowRecordBatch.newBuilder()
                        .setRowCount(2)
                        .setSerializedRecordBatch(
                            serializeArrowBatch(
                                nullableSchema,
                                new String[] {"row-" + batch, null},
                                new Long[] {(long) batch * 10, null},
                                new Integer[] {batch + 1, null},
                                new Float[] {batch + 0.5f, null},
                                new Double[] {batch + 0.25d, null},
                                new Boolean[] {(batch % 2) == 0, null},
                                new byte[][] {expectedBytes, null})))
                .build();
        reader.processReadRowsResponse(response);
        assertEquals(2L, reader.getRowCount());
        assertFalse(reader.readyForNextReadResponse());

        GenericRecord first = reader.readSingleRecord();
        assertEquals("row-" + batch, first.get("name").toString());
        assertEquals((long) batch * 10, first.get("number"));
        assertEquals(batch + 1, first.get("int32_val"));
        assertEquals(batch + 0.5f, (Float) first.get("float32_val"), 0.0001f);
        assertEquals(batch + 0.25d, (Double) first.get("float64_val"), 0.0001d);
        assertEquals((batch % 2) == 0, first.get("bool_val"));
        ByteBuffer buf = (ByteBuffer) first.get("bytes_val");
        byte[] actualBytes = new byte[buf.remaining()];
        buf.get(actualBytes);
        assertArrayEquals(expectedBytes, actualBytes);

        GenericRecord second = reader.readSingleRecord();
        assertNull(second.get("name"));
        assertNull(second.get("number"));
        assertNull(second.get("int32_val"));
        assertNull(second.get("float32_val"));
        assertNull(second.get("float64_val"));
        assertNull(second.get("bool_val"));
        assertNull(second.get("bytes_val"));
        assertTrue(reader.readyForNextReadResponse());

        reader.resetBuffer();
        assertEquals(0L, reader.getRowCount());
        assertTrue(reader.readyForNextReadResponse());
      }

      // Empty batch stream should throw IOException and cleanly reset state without leaking memory.
      ReadRowsResponse emptyResponse =
          ReadRowsResponse.newBuilder()
              .setArrowRecordBatch(
                  ArrowRecordBatch.newBuilder()
                      .setRowCount(1)
                      .setSerializedRecordBatch(ByteString.EMPTY))
              .build();
      assertThrows(IOException.class, () -> reader.processReadRowsResponse(emptyResponse));
      assertEquals(0L, reader.getRowCount());
      assertTrue(reader.readyForNextReadResponse());
    }
  }

  private static ByteString serializeArrowBatch(
      org.apache.arrow.vector.types.pojo.Schema schema,
      String[] names,
      Long[] numbers,
      Integer[] ints,
      Float[] floats,
      Double[] doubles,
      Boolean[] bools,
      byte[][] binaries)
      throws IOException {
    try (RootAllocator alloc = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot root = VectorSchemaRoot.create(schema, alloc)) {
      VarCharVector nameVec = (VarCharVector) root.getVector("name");
      BigIntVector numVec = (BigIntVector) root.getVector("number");
      IntVector intVec = (IntVector) root.getVector("int32_val");
      Float4Vector floatVec = (Float4Vector) root.getVector("float32_val");
      Float8Vector doubleVec = (Float8Vector) root.getVector("float64_val");
      BitVector boolVec = (BitVector) root.getVector("bool_val");
      VarBinaryVector binVec = (VarBinaryVector) root.getVector("bytes_val");
      nameVec.allocateNew(names.length);
      numVec.allocateNew(numbers.length);
      intVec.allocateNew(ints.length);
      floatVec.allocateNew(floats.length);
      doubleVec.allocateNew(doubles.length);
      boolVec.allocateNew(bools.length);
      binVec.allocateNew(binaries.length);
      for (int i = 0; i < names.length; i++) {
        if (names[i] == null) {
          nameVec.setNull(i);
        } else {
          nameVec.setSafe(i, names[i].getBytes(StandardCharsets.UTF_8));
        }
        if (numbers[i] == null) {
          numVec.setNull(i);
        } else {
          numVec.setSafe(i, numbers[i]);
        }
        if (ints[i] == null) {
          intVec.setNull(i);
        } else {
          intVec.setSafe(i, ints[i]);
        }
        if (floats[i] == null) {
          floatVec.setNull(i);
        } else {
          floatVec.setSafe(i, floats[i]);
        }
        if (doubles[i] == null) {
          doubleVec.setNull(i);
        } else {
          doubleVec.setSafe(i, doubles[i]);
        }
        if (bools[i] == null) {
          boolVec.setNull(i);
        } else {
          boolVec.setSafe(i, bools[i] ? 1 : 0);
        }
        if (binaries[i] == null) {
          binVec.setNull(i);
        } else {
          binVec.setSafe(i, binaries[i]);
        }
      }
      root.setRowCount(names.length);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (org.apache.arrow.vector.ipc.message.ArrowRecordBatch batch =
          new VectorUnloader(root).getRecordBatch()) {
        MessageSerializer.serialize(new WriteChannel(Channels.newChannel(out)), batch);
      }
      return ByteString.copyFrom(out.toByteArray());
    }
  }

  private static ByteString serializeArrowSchema(
      org.apache.arrow.vector.types.pojo.Schema arrowSchema) {
    ByteArrayOutputStream byteOutputStream = new ByteArrayOutputStream();
    try {
      MessageSerializer.serialize(
          new WriteChannel(Channels.newChannel(byteOutputStream)), arrowSchema);
    } catch (IOException ex) {
      throw new RuntimeException("Failed to serialize arrow schema.", ex);
    }
    return ByteString.copyFrom(byteOutputStream.toByteArray());
  }
}
