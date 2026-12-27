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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.WindowedValues;
import org.junit.Rule;
import org.junit.Test;

/** Actual HTTP metadata responses verify the runtime planning boundary without Docker. */
public class ClickHousePlanningTest {
  @Rule public TestPipeline pipeline = TestPipeline.create();

  private static byte[] metadata() throws Exception {
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    output.write(2);
    for (String value :
        new String[] {"name", "type", "String", "String", "id", "Int64", "label", "String"}) {
      byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
      output.write(bytes.length);
      output.write(bytes);
    }
    return output.toByteArray();
  }

  private static HttpServer server(AtomicInteger requests) throws Exception {
    HttpServer server =
        HttpServer.create(
            new InetSocketAddress(InetAddress.getByAddress(new byte[] {127, 0, 0, 1}), 0), 0);
    byte[] bytes = metadata();
    server.createContext(
        "/",
        exchange -> {
          requests.incrementAndGet();
          try (InputStream input = exchange.getRequestBody()) {
            byte[] buffer = new byte[4096];
            while (input.read(buffer) != -1) {
              /* Drain request for connection reuse. */
            }
          }
          exchange.sendResponseHeaders(200, bytes.length);
          try (OutputStream output = exchange.getResponseBody()) {
            output.write(bytes);
          }
        });
    server.start();
    return server;
  }

  private static ClickHouseIO.Read read(HttpServer server, Schema schema, int count) {
    Properties properties = new Properties();
    properties.setProperty("compress", "false");
    properties.setProperty("retry", "0");
    return ClickHouseIO.read(
            "http://127.0.0.1:" + server.getAddress().getPort(), "default", properties)
        .withTable("events")
        .withSchema(schema)
        .withPartitioning(
            ClickHouseIO.PartitionStrategy.longRange("id", 0, 100).withNumPartitions(count));
  }

  @Test
  public void plannerValidatesOnceThenRangesSurviveShuffle() throws Exception {
    AtomicInteger requests = new AtomicInteger();
    HttpServer server = server(requests);
    try {
      PCollection<ClickHouseReadPartition> work =
          pipeline.apply(
              new ClickHouseReadPartitions(
                  read(server, Schema.builder().addStringField("label").build(), 4)));
      assertEquals(0, requests.get());
      assertEquals(ClickHouseReadPartitionCoder.of(), work.getCoder());
      PAssert.that(work)
          .containsInAnyOrder(
              ClickHouseReadPartition.forRange(ClickHouseReadRange.of(0, 25, false)),
              ClickHouseReadPartition.forRange(ClickHouseReadRange.of(25, 50, false)),
              ClickHouseReadPartition.forRange(ClickHouseReadRange.of(50, 75, false)),
              ClickHouseReadPartition.forRange(ClickHouseReadRange.of(75, 100, true)));
      pipeline.run().waitUntilFinish();
      assertEquals(1, requests.get());
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void invalidProjectedSchemaEmitsNoPartitionsAndClosesPlanningResources() throws Exception {
    AtomicInteger requests = new AtomicInteger();
    HttpServer server = server(requests);
    try {
      for (Schema schema :
          new Schema[] {
            Schema.builder().addStringField("missing").build(),
            Schema.builder().addInt64Field("label").build()
          }) {
        List<ClickHouseReadPartition> emitted = new ArrayList<>();
        ClickHousePlanAndValidateFn planner =
            new ClickHousePlanAndValidateFn(read(server, schema, 4));
        assertThrows(
            ClickHouseReadValidationException.class,
            () ->
                planner.process(
                    partition ->
                        WindowedValues.builder(WindowedValues.valueInGlobalWindow(partition))
                            .setReceiver(value -> emitted.add(value.getValue()))));
        assertTrue(emitted.isEmpty());
      }
      assertEquals(2, requests.get());
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void readerSetupDoesNotRepeatPlannerMetadataRequests() throws Exception {
    AtomicInteger requests = new AtomicInteger();
    HttpServer server = server(requests);
    try {
      ClickHouseIO.Read read = read(server, Schema.builder().addStringField("label").build(), 4);
      ClickHouseReadFn reader = new ClickHouseReadFn(read);
      reader.setup();
      reader.tearDown();
      assertEquals(0, requests.get());
    } finally {
      server.stop(0);
    }
  }
}
