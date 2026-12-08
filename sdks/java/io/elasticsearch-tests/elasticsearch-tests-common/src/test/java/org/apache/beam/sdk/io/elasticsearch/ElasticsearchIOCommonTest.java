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

import static org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.ConnectionConfiguration;
import static org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.DocToBulk;
import static org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.Write;
import static org.apache.beam.sdk.io.elasticsearch.ElasticsearchIOTestCommon.NUM_DOCS_UTESTS;
import static org.apache.beam.sdk.io.elasticsearch.ElasticsearchIOTestUtils.mapToInputIdString;
import static org.apache.beam.sdk.values.TypeDescriptors.integers;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.BulkIO.StatefulBatching;
import org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.Document;
import org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.DocumentCoder;
import org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.RetryConfiguration.DefaultRetryPredicate;
import org.apache.beam.sdk.io.elasticsearch.ElasticsearchIO.RetryConfiguration.RetryPredicate;
import org.apache.beam.sdk.io.elasticsearch.ElasticsearchIOTestUtils.InjectionMode;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.elasticsearch.client.RestClient;
import org.hamcrest.Description;
import org.hamcrest.Matcher;
import org.hamcrest.TypeSafeMatcher;
import org.hamcrest.collection.IsIterableContainingInAnyOrder;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Version-independent, container-free unit tests for {@link ElasticsearchIO}. */
@SuppressWarnings("nullness")
@RunWith(JUnit4.class)
public class ElasticsearchIOCommonTest {

  private static final RetryPredicate CUSTOM_RETRY_PREDICATE = new DefaultRetryPredicate(400);
  private static final int EXPECTED_RETRIES = 2;
  private static final int MAX_ATTEMPTS = 3;

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  @Test
  public void testMaxParallelRequestsPerWindow() {
    List<Document> data =
        ElasticsearchIOTestUtils.createDocuments(
                NUM_DOCS_UTESTS, InjectionMode.DO_NOT_INJECT_INVALID_DOCS)
            .stream()
            .map(doc -> Document.create().withInputDoc(doc).withTimestamp(Instant.now()))
            .collect(Collectors.toList());

    ConnectionConfiguration connectionConfiguration =
        ConnectionConfiguration.create(new String[] {"http://localhost:9200"}, "test-index");
    Write write =
        ElasticsearchIO.write()
            .withConnectionConfiguration(connectionConfiguration)
            .withMaxParallelRequestsPerWindow(1);

    PCollection<KV<Integer, Iterable<Document>>> batches =
        pipeline.apply(Create.of(data)).apply(StatefulBatching.fromSpec(write.getBulkIO()));

    PCollection<Integer> keyValues =
        batches.apply(
            MapElements.into(integers())
                .via((SerializableFunction<KV<Integer, Iterable<Document>>, Integer>) KV::getKey));

    // Number of unique keys produced should be number of maxParallelRequestsPerWindow * numWindows
    // There is only 1 request (key) per window, and 1 (global) window ie. one key total where
    // key value is 0
    PAssert.that(keyValues).containsInAnyOrder(0);
    PAssert.that(batches).satisfies(new AssertThatHasExpectedContents(0, data));

    pipeline.run();
  }

  @Test
  public void testDocumentCoder() throws Exception {
    List<String> data =
        ElasticsearchIOTestUtils.createDocuments(
            NUM_DOCS_UTESTS, InjectionMode.DO_NOT_INJECT_INVALID_DOCS);

    int randomNum = ThreadLocalRandom.current().nextInt(0, data.size());
    String rawDoc = data.get(randomNum);
    String bulkDoc =
        DocToBulk.createBulkApiEntity(ElasticsearchIO.docToBulk().withBackendVersion(8), rawDoc, 8);
    Document expected =
        Document.create()
            .withInputDoc(rawDoc)
            .withBulkDirective(bulkDoc)
            .withTimestamp(Instant.now())
            .withHasError(randomNum % 2 == 0);

    PipedInputStream in = new PipedInputStream();
    PipedOutputStream out = new PipedOutputStream(in);
    DocumentCoder coder = DocumentCoder.of();
    coder.encode(expected, out);
    Document actual = coder.decode(in);

    assertEquals(expected, actual);
  }

  @Test
  public void testValidSSLAndUsernameConfiguration() throws Exception {
    URL fileUrl = getClass().getClassLoader().getResource("clientkeystore");
    assertNotNull("clientkeystore test resource must exist", fileUrl);
    Path filePath = Paths.get(fileUrl.toURI());

    ConnectionConfiguration configWithSsl =
        ConnectionConfiguration.create(new String[] {"http://localhost:9200"}, "test-index")
            .withUsername("username")
            .withPassword("password")
            .withKeystorePassword("qwerty")
            .withKeystorePath(filePath.toAbsolutePath().toString());

    try (RestClient restClient = configWithSsl.createClient()) {
      assertNotNull("rest client should not be null", restClient);
    }
  }

  @Test
  public void testWriteWithClientResponseExceptionIsRetried() throws Exception {
    try (AlwaysFailServer srv = new AlwaysFailServer(0, 500)) {
      int port = srv.getPort();
      String[] hosts = {String.format("http://localhost:%d", port)};
      ConnectionConfiguration clientConfig = ConnectionConfiguration.create(hosts);

      Write write =
          ElasticsearchIO.write()
              .withConnectionConfiguration(clientConfig)
              .withBackendVersion(8) // Mock server does not return proper version
              .withMaxBatchSize(NUM_DOCS_UTESTS + 1)
              .withMaxBatchSizeBytes(
                  Long.MAX_VALUE) // Max long number to make sure all docs are flushed in one batch.
              .withThrowWriteErrors(false)
              .withRetryConfiguration(
                  ElasticsearchIO.RetryConfiguration.create(MAX_ATTEMPTS, Duration.millis(35000))
                      .withRetryPredicate(CUSTOM_RETRY_PREDICATE))
              .withIdFn(node -> node.path("id").asText())
              .withUseStatefulBatches(true);

      List<String> data =
          ElasticsearchIOTestUtils.createDocuments(1, InjectionMode.DO_NOT_INJECT_INVALID_DOCS);

      PCollectionTuple outputs = pipeline.apply(Create.of(data)).apply(write);

      // The whole batch should fail and direct to tag FAILED_WRITES because of server 500 errors.
      PCollection<String> success =
          outputs
              .get(Write.SUCCESSFUL_WRITES)
              .apply("Convert success to input ID", MapElements.via(mapToInputIdString));

      PCollection<String> fail =
          outputs
              .get(Write.FAILED_WRITES)
              .apply("Convert fails to input ID", MapElements.via(mapToInputIdString));

      PAssert.that(success).empty();
      PAssert.that(fail).containsInAnyOrder("0"); // First and only document

      // Verify response item contains the corresponding error message.
      String expectedError =
          String.format(ElasticsearchIO.BulkIO.RETRY_FAILED_LOG, EXPECTED_RETRIES);
      PAssert.that(outputs.get(Write.FAILED_WRITES))
          .satisfies(responseItemJsonSubstringValidator(expectedError));
      pipeline.run();
    }
  }

  private static SerializableFunction<Iterable<Document>, Void> responseItemJsonSubstringValidator(
      String responseItemSubstring) {
    return input -> {
      for (Document d : input) {
        assertTrue(d.getResponseItemJson().contains(responseItemSubstring));
      }
      return null;
    };
  }

  private static class AssertThatHasExpectedContents
      implements SerializableFunction<Iterable<KV<Integer, Iterable<Document>>>, Void> {

    private final int key;
    private final List<Document> expectedContents;

    AssertThatHasExpectedContents(int key, List<Document> expected) {
      this.key = key;
      this.expectedContents = expected;
    }

    @Override
    public Void apply(Iterable<KV<Integer, Iterable<Document>>> actual) {
      assertThat(
          actual,
          IsIterableContainingInAnyOrder.containsInAnyOrder(
              KvMatcher.isKv(
                  is(key),
                  IsIterableContainingInAnyOrder.containsInAnyOrder(expectedContents.toArray()))));
      return null;
    }
  }

  private static class KvMatcher<K, V> extends TypeSafeMatcher<KV<? extends K, ? extends V>> {
    final Matcher<? super K> keyMatcher;
    final Matcher<? super V> valueMatcher;

    static <K, V> KvMatcher<K, V> isKv(Matcher<K> keyMatcher, Matcher<V> valueMatcher) {
      return new KvMatcher<>(keyMatcher, valueMatcher);
    }

    KvMatcher(Matcher<? super K> keyMatcher, Matcher<? super V> valueMatcher) {
      this.keyMatcher = keyMatcher;
      this.valueMatcher = valueMatcher;
    }

    @Override
    public boolean matchesSafely(KV<? extends K, ? extends V> kv) {
      return keyMatcher.matches(kv.getKey()) && valueMatcher.matches(kv.getValue());
    }

    @Override
    public void describeTo(Description description) {
      description
          .appendText("a KV(")
          .appendValue(keyMatcher)
          .appendText(", ")
          .appendValue(valueMatcher)
          .appendText(")");
    }
  }

  /**
   * Small server that always returns a specified HTTP error code. This is useful to simulate server
   * errors in tests.
   */
  private static final class AlwaysFailServer implements AutoCloseable {
    private final HttpServer server;
    private final int port;

    AlwaysFailServer(int port, int status) throws IOException {
      HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
      this.port = server.getAddress().getPort();
      server.createContext("/", exchange -> handle(exchange, status));
      server.start();

      this.server = server;
    }

    int getPort() {
      return port;
    }

    private static void handle(HttpExchange exchange, int status) throws IOException {
      byte[] response = "Internal Server Error".getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(status, response.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(response);
      }
    }

    @Override
    public void close() {
      if (server != null) {
        server.stop(0);
      }
    }
  }
}
