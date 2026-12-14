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

import com.google.api.services.bigquery.model.TableRow;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.protobuf.DescriptorProtos;
import java.io.IOException;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServices.DatasetService;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.DoFn;
import org.joda.time.Instant;

/** Base dynamicDestinations class used by the Storage API sink. */
abstract class StorageApiDynamicDestinations<T, DestinationT>
    extends DynamicDestinationsHelpers.DelegatingDynamicDestinations<T, DestinationT> {
  public interface MessageConverter<T> {
    TableSchema getTableSchema();

    DescriptorProtos.DescriptorProto getDescriptor(boolean includeCdcColumns) throws Exception;

    StorageApiWritePayload toMessage(
        T element,
        @Nullable RowMutationInformation rowMutationInformation,
        TableRowToStorageApiProto.ErrorCollector collectedExceptions)
        throws Exception;

    default StorageApiWritePayload toMessage(
        T element,
        @Nullable RowMutationInformation rowMutationInformation,
        TableRowToStorageApiProto.ErrorCollector collectedExceptions,
        @Nullable Instant timestamp)
        throws Exception {
      StorageApiWritePayload payload =
          toMessage(element, rowMutationInformation, collectedExceptions);
      return timestamp != null ? payload.withTimestamp(timestamp) : payload;
    }

    TableRow toFailsafeTableRow(T element);

    void updateSchemaFromTable() throws IOException, InterruptedException;

    default void updateSchema(TableSchema schema) {}
  }

  StorageApiDynamicDestinations(DynamicDestinations<T, DestinationT> inner) {
    super(inner);
  }

  public abstract MessageConverter<T> getMessageConverter(
      DestinationT destination,
      PipelineOptions options,
      DatasetService datasetService,
      BigQueryServices.WriteStreamService writeStreamService)
      throws Exception;

  @Override
  void setSideInputAccessorFromProcessContext(DoFn<?, ?>.ProcessContext context) {
    super.setSideInputAccessorFromProcessContext(context);
    inner.setSideInputAccessorFromProcessContext(context);
  }

  @Override
  void setSideInputAccessorFromOnTimerContext(DoFn<?, ?>.OnTimerContext context) {
    super.setSideInputAccessorFromOnTimerContext(context);
    inner.setSideInputAccessorFromOnTimerContext(context);
  }

  @Override
  void setSideInputAccessorFromOnWindowExpirationContext(
      DoFn<?, ?>.OnWindowExpirationContext context) {
    super.setSideInputAccessorFromOnWindowExpirationContext(context);
    inner.setSideInputAccessorFromOnWindowExpirationContext(context);
  }
}
