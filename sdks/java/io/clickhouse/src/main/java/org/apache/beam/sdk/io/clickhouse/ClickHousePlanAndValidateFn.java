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
import org.apache.beam.sdk.transforms.DoFn;

/** One logical runtime planning item; Beam may re-execute it on retry. */
final class ClickHousePlanAndValidateFn extends DoFn<byte[], ClickHouseReadPartition> {
  private final ClickHouseReadConfiguration configuration;

  ClickHousePlanAndValidateFn(ClickHouseIO.Read read) {
    configuration = new ClickHouseReadConfiguration(read);
  }

  @ProcessElement
  public void process(OutputReceiver<ClickHouseReadPartition> output) throws Exception {
    if (configuration.query() != null) {
      // Execute arbitrary SQL only in the reader; validate its actual response metadata there.
      output.output(ClickHouseReadPartition.singleQuery());
      return;
    }
    try (Client client = ClickHouseReadClient.create(configuration)) {
      ClickHousePartitionValidator.validate(client, configuration);
    }
    for (ClickHouseReadRange range : checkStateNotNull(configuration.partitioning()).ranges()) {
      output.output(ClickHouseReadPartition.forRange(range));
    }
  }
}
