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

import com.google.cloud.bigquery.storage.v1.ReadRowsResponse;
import com.google.cloud.bigquery.storage.v1.ReadSession;
import java.io.IOException;
import javax.annotation.Nullable;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.extensions.arrow.ArrowConversion;
import org.apache.beam.sdk.extensions.arrow.ArrowConversion.RecordBatchRowIterator;
import org.apache.beam.sdk.extensions.avro.schemas.utils.AvroUtils;
import org.apache.beam.sdk.values.Row;

class BigQueryStorageArrowReader implements BigQueryStorageReader {

  private final Schema arrowSchema;
  private final org.apache.beam.sdk.schemas.Schema beamSchema;
  private final org.apache.avro.Schema avroSchema;
  private @Nullable RootAllocator alloc;
  private @Nullable VectorSchemaRoot vectorRoot;
  private @Nullable VectorLoader vectorLoader;
  private @Nullable RecordBatchRowIterator recordBatchIterator;
  private boolean hasLoadedBatch;
  private long rowCount;

  BigQueryStorageArrowReader(ReadSession readSession) throws IOException {
    this.arrowSchema =
        ArrowConversion.arrowSchemaFromInput(
            readSession.getArrowSchema().getSerializedSchema().newInput());
    this.beamSchema = ArrowConversion.ArrowSchemaTranslator.toBeamSchema(this.arrowSchema);
    this.avroSchema = AvroUtils.toAvroSchema(this.beamSchema);
    this.rowCount = 0;
    this.alloc = null;
    this.vectorRoot = null;
    this.vectorLoader = null;
    this.recordBatchIterator = null;
    this.hasLoadedBatch = false;
  }

  @Override
  public void processReadRowsResponse(ReadRowsResponse readRowsResponse) throws IOException {
    hasLoadedBatch = false;
    com.google.cloud.bigquery.storage.v1.ArrowRecordBatch recordBatch =
        readRowsResponse.getArrowRecordBatch();
    rowCount = recordBatch.getRowCount();
    RootAllocator currentAlloc = this.alloc;
    VectorSchemaRoot currentRoot = this.vectorRoot;
    VectorLoader currentLoader = this.vectorLoader;
    RecordBatchRowIterator currentIterator = this.recordBatchIterator;
    if (currentAlloc == null
        || currentRoot == null
        || currentLoader == null
        || currentIterator == null) {
      cleanUp();
      RootAllocator newAlloc = new RootAllocator(Long.MAX_VALUE);
      VectorSchemaRoot newRoot = null;
      try {
        newRoot = VectorSchemaRoot.create(arrowSchema, newAlloc);
        VectorLoader newLoader = new VectorLoader(newRoot);
        RecordBatchRowIterator newIterator =
            ArrowConversion.rowsFromRecordBatch(beamSchema, newRoot);
        this.alloc = newAlloc;
        this.vectorRoot = newRoot;
        this.vectorLoader = newLoader;
        this.recordBatchIterator = newIterator;
        currentAlloc = newAlloc;
        currentRoot = newRoot;
        currentLoader = newLoader;
        currentIterator = newIterator;
      } catch (Throwable t) {
        if (newRoot != null) {
          newRoot.close();
        }
        newAlloc.close();
        throw t;
      }
    }
    try {
      ArrowConversion.loadSerializedRecordBatch(
          currentRoot,
          currentLoader,
          recordBatch.getSerializedRecordBatch().newInput(),
          currentAlloc);
      currentIterator.reset();
      hasLoadedBatch = true;
    } catch (Throwable t) {
      rowCount = 0;
      cleanUp();
      throw t;
    }
  }

  @Override
  public long getRowCount() {
    return rowCount;
  }

  @Override
  public GenericRecord readSingleRecord() throws IOException {
    if (!hasLoadedBatch || recordBatchIterator == null) {
      throw new IOException("Not Initialized");
    }
    Row row = recordBatchIterator.next();
    // TODO(https://github.com/apache/beam/issues/21076): Update this interface to expect a Row, and
    // avoid converting Arrow data to GenericRecord.
    return AvroUtils.toGenericRecord(row, avroSchema);
  }

  @Override
  public boolean readyForNextReadResponse() throws IOException {
    return !hasLoadedBatch || recordBatchIterator == null || !recordBatchIterator.hasNext();
  }

  @Override
  public void resetBuffer() {
    hasLoadedBatch = false;
    rowCount = 0;
    if (vectorRoot != null) {
      vectorRoot.clear();
    }
    if (recordBatchIterator != null) {
      recordBatchIterator.reset();
    }
  }

  private void cleanUp() {
    hasLoadedBatch = false;
    if (recordBatchIterator != null) {
      recordBatchIterator.close();
      recordBatchIterator = null;
      vectorRoot = null;
    } else if (vectorRoot != null) {
      vectorRoot.close();
      vectorRoot = null;
    }
    vectorLoader = null;
    if (alloc != null) {
      alloc.close();
      alloc = null;
    }
  }

  @Override
  public void close() {
    this.cleanUp();
  }
}
