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

import com.clickhouse.client.api.Client;
import java.io.IOException;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

/** Shared connection setup for planning and reading. */
final class ClickHouseReadClient {
  private ClickHouseReadClient() {}

  static Client create(ClickHouseReadConfiguration configuration) throws IOException {
    Properties properties = configuration.properties();
    Map<String, String> options =
        properties.stringPropertyNames().stream()
            .filter(key -> !key.equals("user") && !key.equals("password"))
            .collect(Collectors.toMap(key -> key, key -> properties.getProperty(key, "")));
    try {
      Client.Builder builder =
          new Client.Builder()
              .addEndpoint(configuration.clickHouseUrl())
              .setDefaultDatabase(configuration.database())
              .setUsername(properties.getProperty("user", "default"))
              .setPassword(properties.getProperty("password", ""))
              .setOptions(options)
              .setClientName(ClickHouseIO.buildClientName(properties));
      if (Boolean.parseBoolean(properties.getProperty("compress", "false"))) {
        builder.compressServerResponse(true).compressClientRequest(true);
      }
      return builder.build();
    } catch (Exception e) {
      throw new IOException("Unable to create ClickHouse read client", e);
    }
  }
}
