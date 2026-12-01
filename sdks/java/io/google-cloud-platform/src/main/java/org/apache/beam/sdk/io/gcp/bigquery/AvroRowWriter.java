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

import java.io.IOException;
import org.apache.avro.Schema;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.io.DatumWriter;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.util.MimeTypes;
import org.checkerframework.checker.nullness.qual.Nullable;

class AvroRowWriter<AvroT, T> extends BigQueryRowWriter<T> {
  private final DataFileWriter<AvroT> writer;
  private final Schema schema;
  private final SerializableFunction<AvroWriteRequest<T>, AvroT> toAvroRecord;

  AvroRowWriter(
      String basename,
      Schema schema,
      SerializableFunction<AvroWriteRequest<T>, AvroT> toAvroRecord,
      SerializableFunction<Schema, DatumWriter<AvroT>> writerFactory)
      throws Exception {
    super(basename, MimeTypes.BINARY);

    this.schema = schema;
    this.toAvroRecord = toAvroRecord;
    // getOutputStream() is established by the superclass constructor, which the checker
    // cannot see through the partially-initialized receiver.
    @SuppressWarnings("nullness")
    DataFileWriter<AvroT> initializedWriter =
        new DataFileWriter<>(writerFactory.apply(schema)).create(schema, getOutputStream());
    this.writer = initializedWriter;
  }

  @Override
  public void write(T element) throws IOException, BigQueryRowSerializationException {
    AvroWriteRequest<T> writeRequest = new AvroWriteRequest<>(element, schema);
    AvroT serializedRequest;
    try {
      serializedRequest = toAvroRecord.apply(writeRequest);
    } catch (Exception e) {
      throw new BigQueryRowSerializationException(e);
    }
    try {
      writer.append(serializedRequest);
    } catch (DataFileWriter.AppendWriteException e) {
      org.apache.avro.UnresolvedUnionException unionError = findUnresolvedUnion(e);
      if (unionError != null && isNestedRecordMismatch(unionError)) {
        throw new BigQueryRowSerializationException(namespaceMismatchMessage(unionError), e);
      }
      throw e;
    }
  }

  private static org.apache.avro.@Nullable UnresolvedUnionException findUnresolvedUnion(
      Throwable error) {
    for (Throwable current = error; current != null; current = current.getCause()) {
      if (current instanceof org.apache.avro.UnresolvedUnionException) {
        return (org.apache.avro.UnresolvedUnionException) current;
      }
    }
    return null;
  }

  private static boolean isNestedRecordMismatch(org.apache.avro.UnresolvedUnionException error) {
    Object datum = error.getUnresolvedDatum();
    if (!(datum instanceof org.apache.avro.generic.GenericContainer)
        || ((org.apache.avro.generic.GenericContainer) datum).getSchema().getType()
            != Schema.Type.RECORD) {
      return false;
    }
    for (Schema branch : error.getUnionSchema().getTypes()) {
      if (branch.getType() == Schema.Type.RECORD) {
        return true;
      }
    }
    return false;
  }

  private static String namespaceMismatchMessage(org.apache.avro.UnresolvedUnionException error) {
    String actual = "unknown";
    Object datum = error.getUnresolvedDatum();
    if (datum instanceof org.apache.avro.generic.GenericContainer) {
      actual = ((org.apache.avro.generic.GenericContainer) datum).getSchema().getFullName();
    }

    String expected = "unknown";
    for (Schema branch : error.getUnionSchema().getTypes()) {
      if (branch.getType() == Schema.Type.RECORD) {
        expected = branch.getFullName();
        break;
      }
    }

    return "Failed to write nested Avro record '"
        + actual
        + "' because it does not match the schema Beam generated from the BigQuery table ('"
        + expected
        + "'). Build the record from request.getSchema(), or supply your own schema with "
        + "withAvroSchemaFactory().";
  }

  public Schema getSchema() {
    return this.schema;
  }

  @Override
  public void close() throws IOException {
    writer.close();
    super.close();
  }
}
