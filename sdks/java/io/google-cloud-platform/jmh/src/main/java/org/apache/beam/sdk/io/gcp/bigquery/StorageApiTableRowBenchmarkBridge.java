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
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.CreateDisposition;
import org.apache.beam.sdk.io.gcp.bigquery.StorageApiDynamicDestinations.MessageConverter;
import org.apache.beam.sdk.io.gcp.bigquery.TableRowToStorageApiProto.ErrorCollector;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Bridge exposing package-private Storage API TableRow converter classes to JMH benchmarks. */
public final class StorageApiTableRowBenchmarkBridge {
  private StorageApiTableRowBenchmarkBridge() {}

  /** Handle wrapping package-private {@link MessageConverter} for {@link TableRow} benchmarks. */
  public interface TableRowConverterHandle {
    StorageApiWritePayload toMessage(
        TableRow row,
        @Nullable RowMutationInformation rowMutationInformation,
        ErrorCollector collectedExceptions)
        throws Exception;
  }

  private static final class StaticDynamicDestinations
      extends DynamicDestinations<TableRow, TableDestination> {
    private final TableDestination destination;
    private final String schemaJson;

    StaticDynamicDestinations(String tableSpec, TableSchema schema) {
      this.destination = new TableDestination(tableSpec, null);
      this.schemaJson = BigQueryHelpers.toJsonString(schema);
    }

    @Override
    public TableDestination getDestination(@Nullable ValueInSingleWindow<TableRow> element) {
      return destination;
    }

    @Override
    public TableDestination getTable(TableDestination destination) {
      return destination;
    }

    @Override
    public TableSchema getSchema(TableDestination destination) {
      return BigQueryHelpers.fromJsonString(schemaJson, TableSchema.class);
    }
  }

  public static TableRowConverterHandle createTableRowConverter(
      String tableSpec, TableSchema schema, boolean usesCdc, boolean autoSchemaUpdates) {
    PipelineOptions options = PipelineOptionsFactory.create();
    StorageApiDynamicDestinationsTableRow<TableRow, TableDestination> dynamicDestinations =
        new StorageApiDynamicDestinationsTableRow<>(
            new StaticDynamicDestinations(tableSpec, schema),
            BigQueryIO.TableRowFormatFunction.fromSerializableFunction(row -> row),
            null,
            usesCdc,
            CreateDisposition.CREATE_NEVER,
            false,
            autoSchemaUpdates,
            false);
    MessageConverter<TableRow> converter =
        dynamicDestinations.getMessageConverter(
            new TableDestination(tableSpec, null), options, null, null);
    return converter::toMessage;
  }
}
