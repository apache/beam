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
package org.apache.beam.sdk.io.elasticsearch;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.beam.sdk.Pipeline.PipelineExecutionException;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.ConnectionConfiguration;
import org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.DocToBulk;
import org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.Document;
import org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.Write;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.ErrorHandler.BadRecordErrorHandler;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.util.CoderUtils;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TimestampedValue;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link ElasticsearchIO.DocToBulk} JSON validation and bulk serialization. */
@RunWith(JUnit4.class)
public class ElasticsearchIODocToBulkTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final int BACKEND_VERSION = 8;

  private static final String DELETE_INJECTION =
      "{\"user\":\"attacker\"}\n{\"delete\":{\"_index\":\"victim\",\"_id\":\"42\"}}";
  private static final String SCRIPT_INJECTION =
      "{\"user\":\"attacker\"}\r\n"
          + "{\"update\":{\"_index\":\"pwned-index\",\"_id\":\"pwned-doc\"}}\r\n"
          + "{\"scripted_upsert\":true,\"upsert\":{},\"script\":{\"lang\":\"painless\","
          + "\"source\":\"ctx._source.proof='PWNED'\"}}";
  private static final String TRAILING_OBJECT =
      "{\"user\":\"attacker\"}{\"delete\":{\"_index\":\"victim\",\"_id\":\"42\"}}";
  private static final String STRUCTURAL_BREAKOUT = "{},\"source\":\"evil\",\"x\":{";
  private static final String MALFORMED_JSON = "{\"scientist\";\"newton\", \"id\":6}";

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static List<DocToBulk> allWriteSpecs() {
    DocToBulk base = ElasticsearchIO.docToBulk().withBackendVersion(BACKEND_VERSION);
    DocToBulk withId = base.withIdFn(node -> node.path("id").asText());
    return Arrays.asList(
        base,
        base.withAppendOnly(true),
        withId.withUsePartialUpdate(true),
        withId.withUpsertScript("ctx._source.user = params.user"),
        withId.withIsDeleteFn(node -> node.path("deleted").asBoolean(false)));
  }

  private static String[] bulkLines(DocToBulk spec, String document) throws IOException {
    return splitBulkLines(DocToBulk.createBulkApiEntity(spec, document, BACKEND_VERSION));
  }

  private static String[] splitBulkLines(String bulkEntity) {
    assertTrue(
        "Bulk entity must end with line separator", bulkEntity.endsWith(System.lineSeparator()));
    String trimmed = bulkEntity.substring(0, bulkEntity.length() - System.lineSeparator().length());
    return trimmed.split("\\r?\\n", -1);
  }

  private static ConnectionConfiguration mockConfig(RecordingBulkServer server) {
    return ConnectionConfiguration.create(new String[] {server.getUrl()}, "target-index")
        .withCompressionEnabled(false);
  }

  private static Set<String> extractBadRecordInputs(Iterable<BadRecord> badRecords) {
    Set<String> inputs = new HashSet<>();
    for (BadRecord br : badRecords) {
      assertNotNull(br.getFailure().getException());
      byte[] encoded = br.getRecord().getEncodedRecord();
      assertNotNull(encoded);
      try {
        inputs.add(CoderUtils.decodeFromByteArray(StringUtf8Coder.of(), encoded));
      } catch (IOException e) {
        throw new AssertionError("Failed to decode BadRecord payload", e);
      }
    }
    return inputs;
  }

  @Test
  public void testCreateBulkApiEntityRejectsInvalidAndInjectedInputs() {
    List<String> invalidInputs =
        Arrays.asList(
            "",
            "[1, 2, 3]",
            DELETE_INJECTION,
            SCRIPT_INJECTION,
            TRAILING_OBJECT,
            STRUCTURAL_BREAKOUT,
            "{\"user\":\"line1\nline2\"}",
            MALFORMED_JSON);
    for (DocToBulk spec : allWriteSpecs()) {
      for (String input : invalidInputs) {
        assertThrows(
            "Expected IOException for input=" + input,
            IOException.class,
            () -> DocToBulk.createBulkApiEntity(spec, input, BACKEND_VERSION));
      }
    }
  }

  @Test
  public void testCreateBulkApiEntityValidDocuments() throws IOException {
    String singleLineDoc = "{\"id\" : \"1\", \"amount\" : 10.00}";
    String prettyDoc =
        "  {\n"
            + "    \"id\": \"1\",\n"
            + "    \"user\": \"alice\",\n"
            + "    \"note\": \"line1\\nline2\"\n"
            + "  }\n";

    DocToBulk indexSpec = ElasticsearchIO.docToBulk().withBackendVersion(BACKEND_VERSION);
    DocToBulk withIdSpec = indexSpec.withIdFn(node -> node.path("id").asText());

    // Single-line JSON is preserved verbatim without re-serialization on both paths
    assertEquals(singleLineDoc, bulkLines(indexSpec, singleLineDoc)[1]);
    assertEquals(singleLineDoc, bulkLines(withIdSpec, singleLineDoc)[1]);

    // Multi-line JSON is compacted onto one line across all write paths
    String[] indexLines = bulkLines(indexSpec, prettyDoc);
    assertEquals(2, indexLines.length);
    JsonNode indexed = MAPPER.readTree(indexLines[1]);
    assertEquals("alice", indexed.get("user").asText());
    assertEquals("line1\nline2", indexed.get("note").asText());

    String[] createLines = bulkLines(indexSpec.withAppendOnly(true), prettyDoc);
    assertEquals(2, createLines.length);
    assertTrue(MAPPER.readTree(createLines[0]).has("create"));

    String[] partialLines = bulkLines(withIdSpec.withUsePartialUpdate(true), prettyDoc);
    assertEquals(2, partialLines.length);
    JsonNode partialBody = MAPPER.readTree(partialLines[1]);
    assertTrue(partialBody.get("doc_as_upsert").asBoolean());
    assertEquals("alice", partialBody.path("doc").get("user").asText());

    String[] scriptLines =
        bulkLines(withIdSpec.withUpsertScript("ctx._source.user = params.user"), prettyDoc);
    assertEquals(2, scriptLines.length);
    JsonNode scriptBody = MAPPER.readTree(scriptLines[1]);
    assertEquals("alice", scriptBody.path("script").path("params").get("user").asText());
    assertEquals("alice", scriptBody.path("upsert").get("user").asText());

    String[] deleteLines =
        bulkLines(
            withIdSpec.withIsDeleteFn(node -> node.path("deleted").asBoolean()),
            "{\n  \"id\": \"1\",\n  \"deleted\": true\n}\n");
    assertEquals(1, deleteLines.length);
    assertEquals("1", MAPPER.readTree(deleteLines[0]).path("delete").path("_id").asText());
  }

  @Test
  public void testWriteRejectsInjectedDocumentByDefault() throws Exception {
    try (RecordingBulkServer server = new RecordingBulkServer()) {
      pipeline
          .apply(Create.of(Collections.singletonList(DELETE_INJECTION)))
          .apply(
              ElasticsearchIO.write()
                  .withConnectionConfiguration(mockConfig(server))
                  .withBackendVersion(BACKEND_VERSION));

      PipelineExecutionException thrown =
          assertThrows(PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
      assertTrue(thrown.getCause() instanceof IOException);
      assertTrue("Server must not receive any _bulk request", server.getBulkBodies().isEmpty());
    }
  }

  @Test
  public void testWriteWithErrorHandlerRoutesInvalidDocsAndPreservesWindows() throws Exception {
    try (RecordingBulkServer server = new RecordingBulkServer()) {
      String validSingleLine = "{\"id\" : 1, \"user\" : \"alice\"}";
      String validPrettyPrinted = "{\n  \"id\": 2,\n  \"user\": \"bob\"\n}";
      List<String> invalidDocs =
          Arrays.asList(DELETE_INJECTION, SCRIPT_INJECTION, MALFORMED_JSON, "[1,2,3]");

      TestStream.Builder<String> streamBuilder =
          TestStream.create(StringUtf8Coder.of())
              .advanceWatermarkTo(new Instant(0))
              .addElements(
                  TimestampedValue.of(validSingleLine, new Instant(1000)),
                  TimestampedValue.of(validPrettyPrinted, new Instant(2000)));
      for (String invalid : invalidDocs) {
        streamBuilder = streamBuilder.addElements(TimestampedValue.of(invalid, new Instant(6000)));
      }

      BadRecordErrorHandler<PCollection<BadRecord>> errorHandler =
          pipeline.registerBadRecordErrorHandler(new EchoBadRecordSink());

      PCollectionTuple results =
          pipeline
              .apply(streamBuilder.advanceWatermarkToInfinity())
              .apply(Window.into(FixedWindows.of(Duration.standardSeconds(5))))
              .apply(
                  ElasticsearchIO.write()
                      .withConnectionConfiguration(mockConfig(server))
                      .withBackendVersion(BACKEND_VERSION)
                      .withErrorHandler(errorHandler));
      errorHandler.close();

      PAssert.that(results.get(Write.SUCCESSFUL_WRITES))
          .inWindow(new IntervalWindow(new Instant(0), new Instant(5000)))
          .satisfies(
              docs -> {
                Set<String> seen = new HashSet<>();
                for (Document doc : docs) {
                  assertFalse(doc.getHasError());
                  seen.add(doc.getInputDoc());
                }
                assertEquals(
                    new HashSet<>(Arrays.asList(validSingleLine, validPrettyPrinted)), seen);
                return null;
              });
      PAssert.that(results.get(Write.FAILED_WRITES)).empty();
      PAssert.that(errorHandler.getOutput())
          .inWindow(new IntervalWindow(new Instant(5000), new Instant(10000)))
          .satisfies(
              badRecords -> {
                assertEquals(new HashSet<>(invalidDocs), extractBadRecordInputs(badRecords));
                return null;
              });

      pipeline.run().waitUntilFinish();

      String combinedBulk = String.join("", server.getBulkBodies());
      assertFalse(combinedBulk.contains("victim"));
      assertFalse(combinedBulk.contains("pwned-index"));
      assertFalse(combinedBulk.contains("painless"));
      assertTrue(combinedBulk.contains(validSingleLine));
      assertTrue(combinedBulk.contains("\"user\":\"bob\""));

      // Only the 2 valid documents (4 NDJSON lines) should reach Elasticsearch
      String[] sentLines = splitBulkLines(combinedBulk);
      assertEquals(4, sentLines.length);
      for (String line : sentLines) {
        assertTrue(MAPPER.readTree(line).isObject());
      }
    }
  }

  private static final class EchoBadRecordSink
      extends PTransform<PCollection<BadRecord>, PCollection<BadRecord>> {
    @Override
    public PCollection<BadRecord> expand(PCollection<BadRecord> input) {
      return input;
    }
  }

  /** Minimal local HTTP server that records raw {@code _bulk} request payloads. */
  private static final class RecordingBulkServer implements AutoCloseable {
    private final HttpServer server;
    private final List<String> bulkBodies = new CopyOnWriteArrayList<>();

    RecordingBulkServer() throws IOException {
      server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
      server.createContext("/", this::handle);
      server.start();
    }

    private void handle(HttpExchange exchange) throws IOException {
      String body = readStream(exchange.getRequestBody());
      if (exchange.getRequestURI().getPath().endsWith("/_bulk")) {
        bulkBodies.add(body);
        int itemCount = body.isEmpty() ? 0 : body.trim().split("\\r?\\n").length / 2;
        StringBuilder items = new StringBuilder();
        for (int i = 0; i < itemCount; i++) {
          if (i > 0) {
            items.append(",");
          }
          items.append("{\"index\":{\"_id\":\"").append(i).append("\",\"status\":201}}");
        }
        sendJson(exchange, "{\"took\":1,\"errors\":false,\"items\":[" + items + "]}");
      } else {
        sendJson(exchange, "{\"version\":{\"number\":\"8.0.0\"}}");
      }
    }

    private static void sendJson(HttpExchange exchange, String json) throws IOException {
      byte[] response = json.getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().add("Content-Type", "application/json");
      exchange.sendResponseHeaders(200, response.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(response);
      }
    }

    private static String readStream(InputStream in) throws IOException {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      byte[] buffer = new byte[4096];
      int read;
      while ((read = in.read(buffer)) != -1) {
        out.write(buffer, 0, read);
      }
      return out.toString(StandardCharsets.UTF_8.name());
    }

    String getUrl() {
      String host = server.getAddress().getAddress().getHostAddress();
      return (host.contains(":") ? "http://[" + host + "]:" : "http://" + host + ":")
          + server.getAddress().getPort();
    }

    List<String> getBulkBodies() {
      return bulkBodies;
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }
}
