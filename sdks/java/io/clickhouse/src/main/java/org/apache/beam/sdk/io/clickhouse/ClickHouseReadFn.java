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
package org.apache.beam.sdk.io.clickhouse;

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.query.QueryResponse;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseFormat;
import java.io.IOException;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.Row;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Executes bounded read work items on a worker without replaying partially emitted results. */
final class ClickHouseReadFn extends DoFn<ClickHouseReadPartition, Row> {
  private final ClickHouseReadConfiguration configuration;
  private transient @Nullable Client client;

  ClickHouseReadFn(ClickHouseIO.Read configuration) {
    this.configuration = new ClickHouseReadConfiguration(configuration);
  }

  @Setup
  public void setup() throws IOException {
    client = ClickHouseReadClient.create(configuration);
  }

  @ProcessElement
  public void process(@Element ClickHouseReadPartition partition, OutputReceiver<Row> output)
      throws Exception {
    Client activeClient =
        checkStateNotNull(client, "ClickHouse query reader has not been initialized");
    Schema schema = configuration.schema();
    ClickHouseReadSql statement = ClickHouseReadSql.forPartition(configuration, partition);
    QuerySettings settings =
        new QuerySettings().setFormat(ClickHouseFormat.RowBinaryWithNamesAndTypes);
    try (QueryResponse response =
            ClickHouseReadResources.await(
                activeClient.query(statement.sql(), statement.parameters(), settings));
        ClickHouseBinaryFormatReader reader = activeClient.newBinaryFormatReader(response)) {
      ClickHouseRowReader rowReader = ClickHouseRowReader.bind(schema, reader.getSchema());
      while (true) {
        // The reader can serve buffered rows without blocking, so interruption needs an explicit
        // check to stop emission promptly after cancellation.
        ClickHouseReadResources.checkInterrupted();
        if (!reader.hasNext()) {
          break;
        }
        reader.next();
        Row row = rowReader.readRow(reader::readValue);
        output.output(row);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw e;
    }
  }

  @Teardown
  public void tearDown() throws IOException {
    Client activeClient = client;
    client = null;
    if (activeClient != null) {
      try {
        activeClient.close();
      } catch (Exception e) {
        throw new IOException("Unable to close ClickHouse read client", e);
      }
    }
  }
}
