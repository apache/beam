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
import com.google.api.services.bigquery.model.TableSchema;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import java.io.IOException;
import java.util.Optional;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryServices.DatasetService;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.util.Preconditions;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;

/** Storage API DynamicDestinations used when the input is a Beam Row. */
class StorageApiDynamicDestinationsGenericRecord<T, DestinationT extends @NonNull Object>
    extends StorageApiDynamicDestinations<T, DestinationT> {

  private final SerializableFunction<AvroWriteRequest<T>, GenericRecord> toGenericRecord;
  private final SerializableFunction<@Nullable TableSchema, Schema> schemaFactory;
  private final BigQueryIO.@Nullable TableRowFormatFunction<T> formatRecordOnFailureFunction;

  private boolean usesCdc;

  StorageApiDynamicDestinationsGenericRecord(
      DynamicDestinations<T, DestinationT> inner,
      SerializableFunction<@Nullable TableSchema, Schema> schemaFactory,
      SerializableFunction<AvroWriteRequest<T>, GenericRecord> toGenericRecord,
      BigQueryIO.@Nullable TableRowFormatFunction<T> formatRecordOnFailureFunction,
      boolean usesCdc) {
    super(inner);
    this.toGenericRecord = toGenericRecord;
    this.schemaFactory = schemaFactory;
    this.formatRecordOnFailureFunction = formatRecordOnFailureFunction;
    this.usesCdc = usesCdc;
  }

  @Override
  public MessageConverter<T> getMessageConverter(
      DestinationT destination,
      PipelineOptions pipelineOptions,
      DatasetService datasetService,
      BigQueryServices.WriteStreamService writeStreamService)
      throws Exception {
    return new GenericRecordConverter(destination);
  }

  class GenericRecordConverter implements MessageConverter<T> {

    final com.google.cloud.bigquery.storage.v1.TableSchema protoTableSchema;
    final Schema avroSchema;
    final Descriptor descriptor;
    final @javax.annotation.Nullable Descriptor cdcDescriptor;
    final StorageApiDirectProtoSerializer.CompiledGenericRecordSerializer directSerializer;
    final StorageApiDirectProtoSerializer.@Nullable CompiledGenericRecordSerializer
        directCdcSerializer;
    // Bounded identity-keyed cache for dynamic per-record schemas that differ from avroSchema.
    private final Cache<
            Schema, Optional<StorageApiDirectProtoSerializer.CompiledGenericRecordSerializer>>
        dynamicSerializers = CacheBuilder.newBuilder().weakKeys().maximumSize(16).build();
    private final @Nullable
        Cache<Schema, Optional<StorageApiDirectProtoSerializer.CompiledGenericRecordSerializer>>
        dynamicCdcSerializers;

    GenericRecordConverter(DestinationT destination) throws Exception {
      avroSchema = schemaFactory.apply(getSchema(destination));
      protoTableSchema =
          AvroGenericRecordToStorageApiProto.protoTableSchemaFromAvroSchema(avroSchema);

      descriptor =
          TableRowToStorageApiProto.getDescriptorFromTableSchema(protoTableSchema, true, false);
      this.directSerializer =
          StorageApiDirectProtoSerializer.CompiledGenericRecordSerializer.compile(
              avroSchema, descriptor);
      if (usesCdc) {
        cdcDescriptor =
            TableRowToStorageApiProto.getDescriptorFromTableSchema(protoTableSchema, true, true);
        this.directCdcSerializer =
            StorageApiDirectProtoSerializer.CompiledGenericRecordSerializer.compile(
                avroSchema, cdcDescriptor);
        this.dynamicCdcSerializers = CacheBuilder.newBuilder().weakKeys().maximumSize(16).build();
      } else {
        cdcDescriptor = null;
        this.directCdcSerializer = null;
        this.dynamicCdcSerializers = null;
      }
    }

    @Override
    public void updateSchemaFromTable() throws IOException, InterruptedException {}

    @Override
    @SuppressWarnings("ReferenceEquality")
    public StorageApiWritePayload toMessage(
        T element,
        @Nullable RowMutationInformation rowMutationInformation,
        TableRowToStorageApiProto.ErrorCollector collectedExceptions)
        throws Exception {
      return toMessage(element, rowMutationInformation, collectedExceptions, null);
    }

    @Override
    @SuppressWarnings("ReferenceEquality")
    public StorageApiWritePayload toMessage(
        T element,
        @Nullable RowMutationInformation rowMutationInformation,
        TableRowToStorageApiProto.ErrorCollector collectedExceptions,
        @Nullable Instant timestamp)
        throws Exception {
      String changeType = null;
      String changeSequenceNum = null;
      Descriptor descriptorToUse = descriptor;
      StorageApiDirectProtoSerializer.CompiledGenericRecordSerializer serializerToUse =
          directSerializer;
      if (rowMutationInformation != null) {
        changeType = rowMutationInformation.getMutationType().toString();
        changeSequenceNum = rowMutationInformation.getChangeSequenceNumber();
        descriptorToUse = Preconditions.checkStateNotNull(cdcDescriptor);
        serializerToUse = Preconditions.checkStateNotNull(directCdcSerializer);
      }
      GenericRecord record = toGenericRecord.apply(new AvroWriteRequest<>(element, avroSchema));
      org.apache.avro.Schema recSchema = record.getSchema();
      byte[] payloadBytes;
      StorageApiDirectProtoSerializer.@Nullable CompiledGenericRecordSerializer activeSerializer =
          null;
      if (serializerToUse.matchesSchema(recSchema)) {
        activeSerializer = serializerToUse;
      } else {
        Cache<Schema, Optional<StorageApiDirectProtoSerializer.CompiledGenericRecordSerializer>>
            cache =
                rowMutationInformation != null
                    ? Preconditions.checkStateNotNull(dynamicCdcSerializers)
                    : dynamicSerializers;
        final Descriptor targetDescriptor = descriptorToUse;
        Optional<StorageApiDirectProtoSerializer.CompiledGenericRecordSerializer> cached =
            cache.get(
                recSchema,
                () -> {
                  try {
                    return Optional.of(
                        StorageApiDirectProtoSerializer.CompiledGenericRecordSerializer.compile(
                            recSchema, targetDescriptor));
                  } catch (RuntimeException e) {
                    return Optional.empty();
                  }
                });
        activeSerializer = cached.orElse(null);
      }
      if (activeSerializer != null) {
        payloadBytes = activeSerializer.serialize(record, changeType, changeSequenceNum);
      } else {
        Message msg =
            AvroGenericRecordToStorageApiProto.messageFromGenericRecord(
                descriptorToUse, record, changeType, changeSequenceNum);
        payloadBytes = msg.toByteArray();
      }
      return StorageApiWritePayload.of(
          payloadBytes,
          null,
          formatRecordOnFailureFunction != null ? toFailsafeTableRow(element) : null,
          timestamp,
          null);
    }

    @Override
    public TableRow toFailsafeTableRow(T element) {
      if (formatRecordOnFailureFunction != null) {
        return formatRecordOnFailureFunction.apply(null, element);
      } else {
        return BigQueryUtils.convertGenericRecordToTableRow(
            toGenericRecord.apply(new AvroWriteRequest<>(element, avroSchema)));
      }
    }

    @Override
    public com.google.cloud.bigquery.storage.v1.TableSchema getTableSchema() {
      return protoTableSchema;
    }

    @Override
    public DescriptorProtos.DescriptorProto getDescriptor(boolean includeCdcColumns)
        throws Exception {
      return cdcDescriptor != null ? cdcDescriptor.toProto() : descriptor.toProto();
    }
  }
}
