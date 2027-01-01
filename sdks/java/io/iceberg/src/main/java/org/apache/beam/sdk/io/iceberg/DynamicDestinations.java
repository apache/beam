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
package org.apache.beam.sdk.io.iceberg;

import java.io.Serializable;
import java.util.List;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.apache.iceberg.catalog.TableIdentifier;
import org.checkerframework.checker.nullness.qual.Nullable;

public interface DynamicDestinations extends Serializable {

  Schema getDataSchema();

  Row getData(Row element);

  IcebergDestination instantiateDestination(String destination);

  String getTableStringIdentifier(ValueInSingleWindow<Row> element);

  /**
   * Wraps a {@link DynamicDestinations} so instantiated {@link IcebergDestination}s require the
   * target table to already exist instead of auto-creating it during writes.
   */
  static DynamicDestinations existingDestination(DynamicDestinations delegate) {
    return new DynamicDestinations() {
      @Override
      public Schema getDataSchema() {
        return delegate.getDataSchema();
      }

      @Override
      public Row getData(Row element) {
        return delegate.getData(element);
      }

      @Override
      public String getTableStringIdentifier(ValueInSingleWindow<Row> element) {
        return delegate.getTableStringIdentifier(element);
      }

      @Override
      public IcebergDestination instantiateDestination(String destination) {
        IcebergDestination resolved = delegate.instantiateDestination(destination);
        return IcebergDestination.builder()
            .setTableIdentifier(resolved.getTableIdentifier())
            .setFileFormat(resolved.getFileFormat())
            .setTableCreateConfig(resolved.getTableCreateConfig())
            .setRequireExistingTable(true)
            .build();
      }
    };
  }

  static DynamicDestinations singleTable(TableIdentifier tableId, Schema inputSchema) {
    return new OneTableDynamicDestinations(tableId, inputSchema, null, null);
  }

  static DynamicDestinations singleTable(
      TableIdentifier tableId,
      Schema inputSchema,
      @Nullable List<String> partitionFields,
      @Nullable List<String> sortFields) {
    return new OneTableDynamicDestinations(tableId, inputSchema, partitionFields, sortFields);
  }
}
