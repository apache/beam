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

import com.google.cloud.bigquery.storage.v1.TableSchema;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;

/** Bridge exposing package-private Storage API classes to JMH benchmarks. */
public final class StorageApiBenchmarkBridge {
  private StorageApiBenchmarkBridge() {}

  /**
   * Type-safe handle wrapping package-private {@link
   * StorageApiDynamicDestinations.MessageConverter}.
   */
  public interface RowConverter {
    StorageApiWritePayload toMessage(Row row) throws Exception;
  }

  public static StorageApiDynamicDestinations<Row, String> newBeamRowDynamicDestinations(
      DynamicDestinations<Row, String> inner, Schema schema) {
    return new StorageApiDynamicDestinationsBeamRow<>(inner, schema, r -> r, null, false);
  }

  public static ConvertMessagesDoFn<String, Row> newConvertMessagesDoFn(
      StorageApiDynamicDestinations<Row, String> dynamicDestinations,
      BigQueryServices bqServices,
      String operationName,
      TupleTag<BigQueryStorageApiInsertError> failedWritesTag,
      TupleTag<KV<String, StorageApiWritePayload>> successfulWritesTag,
      TupleTag<KV<String, TableSchema>> patchTableSchemaTag,
      TupleTag<KV<String, Row>> retryElementsWaitingForSchemaTag,
      BadRecordRouter badRecordRouter,
      Coder<KV<String, Row>> elementCoder,
      boolean hasSchemaUpdateOptions) {
    return new ConvertMessagesDoFn<>(
        dynamicDestinations,
        bqServices,
        operationName,
        failedWritesTag,
        successfulWritesTag,
        patchTableSchemaTag,
        retryElementsWaitingForSchemaTag,
        null,
        badRecordRouter,
        elementCoder,
        hasSchemaUpdateOptions);
  }

  public static RowConverter getMessageConverter(
      StorageApiDynamicDestinations<Row, String> dynamicDestinations,
      String destination,
      PipelineOptions options,
      BigQueryServices.DatasetService datasetService,
      BigQueryServices.WriteStreamService writeStreamService)
      throws Exception {
    StorageApiDynamicDestinations.MessageConverter<Row> converter =
        dynamicDestinations.getMessageConverter(
            destination, options, datasetService, writeStreamService);
    return row ->
        converter.toMessage(row, null, TableRowToStorageApiProto.ErrorCollector.DONT_COLLECT);
  }
}
