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
import com.google.cloud.bigquery.storage.v1.ProtoSchemaConverter;
import com.google.cloud.bigquery.storage.v1.TableSchema;
import com.google.common.base.Predicates;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServices.DatasetService;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.util.Preconditions;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.joda.time.Instant;

/** Storage API DynamicDestinations used when the input is a compiled protocol buffer. */
class StorageApiDynamicDestinationsProto<T extends Message, DestinationT extends @NonNull Object>
    extends StorageApiDynamicDestinations<T, DestinationT> {
  private final DescriptorProtos.DescriptorProto descriptorProto;
  private final @Nullable BigQueryIO.TableRowFormatFunction<T> formatRecordOnFailureFunction;

  @SuppressWarnings("unchecked")
  StorageApiDynamicDestinationsProto(
      DynamicDestinations<T, DestinationT> inner,
      Class<T> protoClass,
      @Nullable BigQueryIO.TableRowFormatFunction<T> formatRecordOnFailureFunction) {
    super(inner);
    try {
      this.formatRecordOnFailureFunction = formatRecordOnFailureFunction;
      // Method.invoke takes a null receiver for a static method; that is not expressible
      // against the JDK's annotations.
      @SuppressWarnings("nullness")
      Object rawDescriptor = protoClass.getMethod("getDescriptor").invoke(null);
      this.descriptorProto =
          fixNestedTypes((Descriptors.Descriptor) Preconditions.checkStateNotNull(rawDescriptor));
    } catch (IllegalAccessException | InvocationTargetException | NoSuchMethodException e) {
      throw new IllegalArgumentException(e);
    }
  }

  @Override
  public MessageConverter<T> getMessageConverter(
      DestinationT destination,
      PipelineOptions pipelineOptions,
      DatasetService datasetService,
      BigQueryServices.WriteStreamService writeStreamService)
      throws Exception {
    return new Converter(
        TableRowToStorageApiProto.schemaToProtoTableSchema(
            Preconditions.checkStateNotNull(getSchema(destination))));
  }

  class Converter implements MessageConverter<T> {
    TableSchema tableSchema;
    transient @Nullable TableRowToStorageApiProto.SchemaInformation schemaInformation;

    Converter(TableSchema tableSchema) {
      this.tableSchema = tableSchema;
      this.schemaInformation = null;
    }

    @Override
    public TableSchema getTableSchema() {
      return tableSchema;
    }

    @Override
    public void updateSchemaFromTable() throws IOException, InterruptedException {}

    public TableRowToStorageApiProto.SchemaInformation getSchemaInformation() {
      if (this.schemaInformation == null) {
        this.schemaInformation =
            TableRowToStorageApiProto.SchemaInformation.fromTableSchema(tableSchema);
      }
      return this.schemaInformation;
    }

    @Override
    public DescriptorProtos.DescriptorProto getDescriptor(boolean includeCdcColumns)
        throws Exception {
      com.google.common.base.Preconditions.checkArgument(!includeCdcColumns);
      return descriptorProto;
    }

    @Override
    public StorageApiWritePayload toMessage(
        T element,
        @Nullable RowMutationInformation rowMutationInformation,
        TableRowToStorageApiProto.ErrorCollector collectedExceptions)
        throws Exception {
      return toMessage(element, rowMutationInformation, collectedExceptions, null);
    }

    @Override
    public StorageApiWritePayload toMessage(
        T element,
        @Nullable RowMutationInformation rowMutationInformation,
        TableRowToStorageApiProto.ErrorCollector collectedExceptions,
        @Nullable Instant timestamp)
        throws Exception {
      // NB: What makes this path efficient is that the storage API directly understands protos, so
      // we can forward
      // the through directly. This means that we don't currently support ignoreUnknownValues or
      // autoUpdateSchema.
      return StorageApiWritePayload.of(
          element.toByteArray(),
          null,
          formatRecordOnFailureFunction != null ? toFailsafeTableRow(element) : null,
          timestamp,
          null);
    }

    @Override
    public TableRow toFailsafeTableRow(T element) {
      if (formatRecordOnFailureFunction != null) {
        return formatRecordOnFailureFunction.apply(schemaInformation, element);
      } else {
        try {
          return TableRowToStorageApiProto.tableRowFromMessage(
              getSchemaInformation(),
              DynamicMessage.parseFrom(
                  TableRowToStorageApiProto.wrapDescriptorProto(descriptorProto),
                  element.toByteArray()),
              true,
              Predicates.alwaysTrue());
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      }
    }
  }
  ;

  private static DescriptorProtos.DescriptorProto fixNestedTypes(
      Descriptors.Descriptor descriptor) {
    return ProtoSchemaConverter.convert(descriptor).getProtoDescriptor();
  }
}
