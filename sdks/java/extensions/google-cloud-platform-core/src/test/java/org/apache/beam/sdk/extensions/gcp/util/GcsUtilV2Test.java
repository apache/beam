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
package org.apache.beam.sdk.extensions.gcp.util;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpRequestInitializer;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.services.storage.model.StorageObject;
import com.google.auth.Credentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.WriteChannel;
import com.google.cloud.hadoop.util.AsyncWriteChannelOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Bucket;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.CopyWriter;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobWriteOption;
import com.google.cloud.storage.Storage.BucketGetOption;
import com.google.cloud.storage.Storage.CopyRequest;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SeekableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.beam.repackaged.core.org.apache.commons.compress.utils.SeekableInMemoryByteChannel;
import org.apache.beam.runners.core.metrics.CounterCell;
import org.apache.beam.runners.core.metrics.GcpResourceIdentifiers;
import org.apache.beam.runners.core.metrics.MetricsContainerImpl;
import org.apache.beam.runners.core.metrics.MonitoringInfoConstants;
import org.apache.beam.runners.core.metrics.MonitoringInfoMetricName;
import org.apache.beam.sdk.extensions.gcp.auth.NoopCredentialFactory;
import org.apache.beam.sdk.extensions.gcp.auth.TestCredential;
import org.apache.beam.sdk.extensions.gcp.options.GcsOptions;
import org.apache.beam.sdk.extensions.gcp.util.GcsUtil.CreateOptions;
import org.apache.beam.sdk.extensions.gcp.util.GcsUtil.StorageObjectOrIOException;
import org.apache.beam.sdk.extensions.gcp.util.gcsfs.GcsPath;
import org.apache.beam.sdk.io.fs.MoveOptions.StandardMoveOptions;
import org.apache.beam.sdk.metrics.MetricName;
import org.apache.beam.sdk.metrics.MetricsContainer;
import org.apache.beam.sdk.metrics.MetricsEnvironment;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mockito;

/**
 * Unit tests for {@link GcsUtilV2}.
 *
 * <p>Covers three things without making any request to GCS:
 *
 * <ul>
 *   <li>The storage client is configured from the pipeline options (project, credentials,
 *       endpoint), matching what {@link GcsUtilV1} honors.
 *   <li>HTTP metrics and byte counters are installed only when their flags ask for them, and only
 *       when there is a container to report into. The counting logic itself is covered by {@link
 *       TransportTest}.
 *   <li>The results and exceptions that callers depend on match those of {@link GcsUtilV1}, for the
 *       responses of a mocked java-storage client.
 * </ul>
 *
 * <p>End-to-end parity with {@link GcsUtilV1} against real GCS is covered by {@link GcsUtilIT}.
 */
@RunWith(JUnit4.class)
public class GcsUtilV2Test {

  private static final String BUCKET = "test-bucket";
  private static final String READ_PREFIX = "test_read_prefix";
  private static final String WRITE_PREFIX = "test_write_prefix";
  private static final byte[] PAYLOAD = "some_bytes".getBytes(UTF_8);

  @After
  public void tearDown() {
    MetricsEnvironment.setProcessWideContainer(null);
    MetricsEnvironment.setCurrentContainer(null);
  }

  private static GcsOptions gcsOptions() {
    GcsOptions options = PipelineOptionsFactory.as(GcsOptions.class);
    // Avoid resolving application default credentials; no request leaves the process.
    options.setGcpCredential(new TestCredential());
    options.setProject("test-project");
    return options;
  }

  private static GcsUtilV2 gcsUtilV2(boolean performanceMetrics) {
    GcsOptions options = gcsOptions();
    options.setGcsPerformanceMetrics(performanceMetrics);
    return new GcsUtilV2(options);
  }

  private static GcsUtilV2 gcsUtilV2(boolean performanceMetrics, boolean bucketCounters) {
    GcsOptions options = gcsOptions();
    options.setGcsPerformanceMetrics(performanceMetrics);
    options.setEnableBucketReadMetricCounter(bucketCounters);
    options.setEnableBucketWriteMetricCounter(bucketCounters);
    options.setGcsReadCounterPrefix(READ_PREFIX);
    options.setGcsWriteCounterPrefix(WRITE_PREFIX);
    return new GcsUtilV2(options);
  }

  /** The shared (unscoped) storage client of {@code gcsUtil}. */
  private static StorageOptions storageOptionsOf(GcsUtilV2 gcsUtil) {
    return gcsUtil.storageWithHttpMetrics(null, false).getOptions();
  }

  // ---------------------------------------------------------------------------------------------
  // Configuration
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testStorageClientUsesPipelineProject() {
    assertEquals("test-project", storageOptionsOf(gcsUtilV2(false)).getProjectId());
  }

  @Test
  public void testStorageClientUsesPipelineCredentials() {
    GcsOptions options = gcsOptions();
    Credentials credentials = options.getGcpCredential();

    assertSame(credentials, storageOptionsOf(new GcsUtilV2(options)).getCredentials());
  }

  @Test
  public void testNullCredentialMapsToNoCredentials() {
    GcsOptions options = gcsOptions();
    options.setCredentialFactoryClass(NoopCredentialFactory.class);
    options.setGcpCredential(null);

    assertSame(
        NoCredentials.getInstance(), storageOptionsOf(new GcsUtilV2(options)).getCredentials());
  }

  @Test
  public void testDefaultHostWithoutGcsEndpoint() {
    String defaultHost =
        StorageOptions.newBuilder()
            .setProjectId("test-project")
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getHost();

    assertEquals(defaultHost, storageOptionsOf(gcsUtilV2(false)).getHost());
  }

  /** Mirrors {@code GcsUtilV1Test#testGcsEndpoint}: only the root of the endpoint applies to V2. */
  @Test
  public void testGcsEndpointRootIsUsedAsHost() {
    GcsOptions options = gcsOptions();
    options.setGcsEndpoint("http://localhost:4443/storage/v1/");

    assertEquals("http://localhost:4443", storageOptionsOf(new GcsUtilV2(options)).getHost());
  }

  @Test
  public void testGcsEndpointWithoutPort() {
    GcsOptions options = gcsOptions();
    options.setGcsEndpoint("https://storage.example.com/storage/v1/");

    assertEquals("https://storage.example.com", storageOptionsOf(new GcsUtilV2(options)).getHost());
  }

  @Test
  public void testInvalidGcsEndpointIsRejected() {
    GcsOptions options = gcsOptions();
    options.setGcsEndpoint("not a url");

    assertThrows(IllegalArgumentException.class, () -> new GcsUtilV2(options));
  }

  /** A test credential in the given universe domain. */
  private static class UniverseCredential extends TestCredential {
    private final String universeDomain;

    UniverseCredential(String universeDomain) {
      this.universeDomain = universeDomain;
    }

    @Override
    public String getUniverseDomain() {
      return universeDomain;
    }
  }

  /** A test credential whose universe domain cannot be determined. */
  private static class FailingUniverseCredential extends TestCredential {
    @Override
    public String getUniverseDomain() throws IOException {
      throw new IOException("no universe domain");
    }
  }

  @Test
  public void testResolveUniverseDomainPrefersEnvVar() {
    assertEquals(
        "apis-tpczero.goog",
        GcsUtilV2.resolveUniverseDomain(
            " apis-tpczero.goog ", new UniverseCredential("other.goog")));
  }

  @Test
  public void testResolveUniverseDomainFallsBackToCredentials() {
    assertEquals(
        "apis-tpczero.goog",
        GcsUtilV2.resolveUniverseDomain(null, new UniverseCredential("apis-tpczero.goog")));
    assertEquals(
        "apis-tpczero.goog",
        GcsUtilV2.resolveUniverseDomain("", new UniverseCredential("apis-tpczero.goog")));
  }

  @Test
  public void testResolveUniverseDomainReturnsNullForDefaultUniverse() {
    assertNull(GcsUtilV2.resolveUniverseDomain(null, null));
    assertNull(GcsUtilV2.resolveUniverseDomain(Credentials.GOOGLE_DEFAULT_UNIVERSE, null));
    assertNull(GcsUtilV2.resolveUniverseDomain(null, new TestCredential()));
  }

  @Test
  public void testResolveUniverseDomainIgnoresCredentialErrors() {
    assertNull(GcsUtilV2.resolveUniverseDomain(null, new FailingUniverseCredential()));
  }

  @Test
  public void testCredentialsUniverseDomainIsUsedWithoutGcsEndpoint() {
    // Skip if the environment variable is set, since it takes precedence over the credentials.
    assumeTrue(System.getenv(GcsUtilV2.UNIVERSE_DOMAIN_ENV_VAR) == null);
    GcsOptions options = gcsOptions();
    options.setGcpCredential(new UniverseCredential("example.goog"));

    StorageOptions storageOptions = storageOptionsOf(new GcsUtilV2(options));

    assertEquals("example.goog", storageOptions.getUniverseDomain());
    assertEquals("https://storage.example.goog/", storageOptions.getResolvedHost("storage"));
  }

  @Test
  public void testGcsEndpointTakesPrecedenceOverUniverseDomain() {
    GcsOptions options = gcsOptions();
    options.setGcpCredential(new UniverseCredential("example.goog"));
    options.setGcsEndpoint("https://storage.example.com/storage/v1/");

    assertEquals("https://storage.example.com", storageOptionsOf(new GcsUtilV2(options)).getHost());
  }

  // ---------------------------------------------------------------------------------------------
  // HTTP metrics binding
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testSharedClientIsReusedWithoutAContainer() {
    GcsUtilV2 gcsUtil = gcsUtilV2(true);

    Storage read = gcsUtil.storageWithHttpMetrics(null, false);
    Storage write = gcsUtil.storageWithHttpMetrics(null, true);

    // With nothing to count, no per-operation client should be built.
    assertSame(read, write);
  }

  @Test
  public void testScopedClientIsBuiltForAContainer() {
    GcsUtilV2 gcsUtil = gcsUtilV2(true);
    MetricsContainerImpl container = new MetricsContainerImpl(null);

    Storage shared = gcsUtil.storageWithHttpMetrics(null, false);
    Storage scoped = gcsUtil.storageWithHttpMetrics(container, false);

    assertNotSame(shared, scoped);
    assertNotSame(
        shared.getOptions().getTransportOptions(), scoped.getOptions().getTransportOptions());
    // Everything other than the transport must carry over from the shared client.
    assertEquals(shared.getOptions().getProjectId(), scoped.getOptions().getProjectId());
    assertEquals(shared.getOptions().getHost(), scoped.getOptions().getHost());
    assertSame(shared.getOptions().getCredentials(), scoped.getOptions().getCredentials());
  }

  private static long counter(MetricsContainerImpl container, String name) {
    return container.getCounter(MetricName.named(GcsUtil.METRIC_NAMESPACE, name)).getCumulative();
  }

  /** Executes one request through {@code initializer} against a mock transport. */
  private static void executeOneRequest(HttpRequestInitializer initializer) throws IOException {
    MockHttpTransport transport =
        new MockHttpTransport.Builder()
            .setLowLevelHttpResponse(new MockLowLevelHttpResponse().setStatusCode(200))
            .build();
    transport
        .createRequestFactory(initializer)
        .buildGetRequest(new GenericUrl("https://storage.googleapis.com/test"))
        .execute();
  }

  private static HttpRequestInitializer initializerOf(Storage client) {
    return ((HttpTransportOptions) client.getOptions().getTransportOptions())
        .getHttpRequestInitializer(client.getOptions());
  }

  /**
   * The scoped client must hand out a request initializer that counts, since that is the only way
   * the HTTP counters reach the container.
   */
  @Test
  public void testScopedClientInitializerCountsRequests() throws IOException {
    GcsUtilV2 gcsUtil = gcsUtilV2(true);
    MetricsContainerImpl container = new MetricsContainerImpl(null);

    executeOneRequest(initializerOf(gcsUtil.storageWithHttpMetrics(container, false)));

    assertEquals(1, counter(container, "gcs_http_read_request_count"));
    assertEquals(1, counter(container, "gcs_http_read_status_2xx"));
  }

  @Test
  public void testWriteDirectionIsCountedSeparately() throws IOException {
    GcsUtilV2 gcsUtil = gcsUtilV2(true);
    MetricsContainerImpl container = new MetricsContainerImpl(null);

    executeOneRequest(initializerOf(gcsUtil.storageWithHttpMetrics(container, true)));

    assertEquals(1, counter(container, "gcs_http_write_request_count"));
    assertEquals(0, counter(container, "gcs_http_read_request_count"));
  }

  /**
   * The flag is the actual gate: with performance metrics disabled no container is resolved, so
   * open() and create() pass null and no scoped client or HTTP counter is ever produced.
   */
  @Test
  public void testPerformanceMetricsFlagGatesTheContainer() {
    MetricsContainerImpl current = new MetricsContainerImpl(null);
    MetricsEnvironment.setCurrentContainer(current);
    try {
      assertSame(current, gcsUtilV2(true).performanceMetricsContainer());
      assertNull(gcsUtilV2(false).performanceMetricsContainer());
    } finally {
      MetricsEnvironment.setCurrentContainer(null);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Byte counters (mirrors GcsUtilV1Test#testReadMetrics / #testWriteMetrics for V1)
  // ---------------------------------------------------------------------------------------------

  private static @Nullable Long counterOrNull(MetricsContainerImpl container, MetricName name) {
    CounterCell cell = container.tryGetCounter(name);
    return cell == null ? null : cell.getCumulative();
  }

  private static @Nullable Long bucketCounter(MetricsContainerImpl container, String prefix) {
    return counterOrNull(container, MetricName.named(GcsUtil.class, prefix + "_" + BUCKET));
  }

  private static @Nullable Long gcsCounter(MetricsContainerImpl container, String name) {
    return counterOrNull(container, MetricName.named(GcsUtil.METRIC_NAMESPACE, name));
  }

  /** Reads {@link #PAYLOAD} through V2's read wrapper, bound to {@code bound}. */
  private static void readPayload(GcsUtilV2 gcsUtil, @Nullable MetricsContainerImpl bound)
      throws IOException {
    try (SeekableByteChannel channel =
        gcsUtil.wrapInCounting(new SeekableInMemoryByteChannel(PAYLOAD), BUCKET, bound)) {
      assertEquals(PAYLOAD.length, channel.read(ByteBuffer.allocate(PAYLOAD.length)));
    }
  }

  /** Writes {@link #PAYLOAD} through V2's write wrapper, bound to {@code bound}. */
  private static void writePayload(GcsUtilV2 gcsUtil, @Nullable MetricsContainerImpl bound)
      throws IOException {
    try (WritableByteChannel channel =
        gcsUtil.wrapInCounting(Channels.newChannel(new ByteArrayOutputStream()), BUCKET, bound)) {
      assertEquals(PAYLOAD.length, channel.write(ByteBuffer.wrap(PAYLOAD)));
    }
  }

  @Test
  public void testReadCountersWhenAllEnabled() throws IOException {
    MetricsContainerImpl container = new MetricsContainerImpl(null);
    MetricsEnvironment.setCurrentContainer(container);

    readPayload(gcsUtilV2(true, true), container);

    assertEquals(Long.valueOf(PAYLOAD.length), bucketCounter(container, READ_PREFIX));
    assertEquals(
        Long.valueOf(PAYLOAD.length), gcsCounter(container, "gcs_http_read_wire_bytes_received"));
    assertNull(bucketCounter(container, WRITE_PREFIX));
    assertNull(gcsCounter(container, "gcs_http_write_wire_bytes_sent"));
  }

  @Test
  public void testWriteCountersWhenAllEnabled() throws IOException {
    MetricsContainerImpl container = new MetricsContainerImpl(null);
    MetricsEnvironment.setCurrentContainer(container);

    writePayload(gcsUtilV2(true, true), container);

    assertEquals(Long.valueOf(PAYLOAD.length), bucketCounter(container, WRITE_PREFIX));
    assertEquals(
        Long.valueOf(PAYLOAD.length), gcsCounter(container, "gcs_http_write_wire_bytes_sent"));
    assertNull(bucketCounter(container, READ_PREFIX));
    assertNull(gcsCounter(container, "gcs_http_read_wire_bytes_received"));
  }

  @Test
  public void testChannelsAreNotWrappedWhenAllDisabled() throws IOException {
    MetricsContainerImpl container = new MetricsContainerImpl(null);
    MetricsEnvironment.setCurrentContainer(container);
    GcsUtilV2 gcsUtil = gcsUtilV2(false, false);
    SeekableByteChannel readChannel = new SeekableInMemoryByteChannel(PAYLOAD);
    WritableByteChannel writeChannel = Channels.newChannel(new ByteArrayOutputStream());

    assertSame(readChannel, gcsUtil.wrapInCounting(readChannel, BUCKET, container));
    assertSame(writeChannel, gcsUtil.wrapInCounting(writeChannel, BUCKET, container));
  }

  @Test
  public void testOnlyBucketCountersWhenPerformanceMetricsDisabled() throws IOException {
    MetricsContainerImpl container = new MetricsContainerImpl(null);
    MetricsEnvironment.setCurrentContainer(container);
    GcsUtilV2 gcsUtil = gcsUtilV2(false, true);

    readPayload(gcsUtil, container);
    writePayload(gcsUtil, container);

    assertEquals(Long.valueOf(PAYLOAD.length), bucketCounter(container, READ_PREFIX));
    assertEquals(Long.valueOf(PAYLOAD.length), bucketCounter(container, WRITE_PREFIX));
    assertNull(gcsCounter(container, "gcs_http_read_wire_bytes_received"));
    assertNull(gcsCounter(container, "gcs_http_write_wire_bytes_sent"));
  }

  @Test
  public void testOnlyWireBytesWhenBucketCountersDisabled() throws IOException {
    MetricsContainerImpl container = new MetricsContainerImpl(null);
    MetricsEnvironment.setCurrentContainer(container);
    GcsUtilV2 gcsUtil = gcsUtilV2(true, false);

    readPayload(gcsUtil, container);
    writePayload(gcsUtil, container);

    assertNull(bucketCounter(container, READ_PREFIX));
    assertNull(bucketCounter(container, WRITE_PREFIX));
    assertEquals(
        Long.valueOf(PAYLOAD.length), gcsCounter(container, "gcs_http_read_wire_bytes_received"));
    assertEquals(
        Long.valueOf(PAYLOAD.length), gcsCounter(container, "gcs_http_write_wire_bytes_sent"));
  }

  /** Without a bound container there is nowhere to report wire bytes, so nothing is wrapped. */
  @Test
  public void testWireBytesRequireABoundContainer() {
    GcsUtilV2 gcsUtil = gcsUtilV2(true, false);
    SeekableByteChannel readChannel = new SeekableInMemoryByteChannel(PAYLOAD);
    WritableByteChannel writeChannel = Channels.newChannel(new ByteArrayOutputStream());

    assertSame(readChannel, gcsUtil.wrapInCounting(readChannel, BUCKET, null));
    assertSame(writeChannel, gcsUtil.wrapInCounting(writeChannel, BUCKET, null));
  }

  /**
   * Wire bytes go to the container bound when the channel was created, even if a different
   * container is current while the bytes are read or written.
   */
  @Test
  public void testWireBytesAreAttributedToTheBoundContainer() throws IOException {
    MetricsContainerImpl bound = new MetricsContainerImpl("bound");
    MetricsContainerImpl other = new MetricsContainerImpl("other");
    GcsUtilV2 gcsUtil = gcsUtilV2(true, false);
    SeekableByteChannel readChannel =
        gcsUtil.wrapInCounting(new SeekableInMemoryByteChannel(PAYLOAD), BUCKET, bound);
    WritableByteChannel writeChannel =
        gcsUtil.wrapInCounting(Channels.newChannel(new ByteArrayOutputStream()), BUCKET, bound);

    MetricsEnvironment.setCurrentContainer(other);
    readChannel.read(ByteBuffer.allocate(PAYLOAD.length));
    writeChannel.write(ByteBuffer.wrap(PAYLOAD));
    readChannel.close();
    writeChannel.close();

    assertEquals(
        Long.valueOf(PAYLOAD.length), gcsCounter(bound, "gcs_http_read_wire_bytes_received"));
    assertEquals(Long.valueOf(PAYLOAD.length), gcsCounter(bound, "gcs_http_write_wire_bytes_sent"));
    assertNull(gcsCounter(other, "gcs_http_read_wire_bytes_received"));
    assertNull(gcsCounter(other, "gcs_http_write_wire_bytes_sent"));
  }

  /**
   * The chunk size decides how many requests a write costs, and the two clients do not default to
   * the same one, so a drift here is a silent throughput regression rather than a test failure.
   */
  @Test
  public void testDefaultUploadChunkSizeMatchesV1() {
    assertEquals(
        AsyncWriteChannelOptions.DEFAULT.getUploadChunkSize(),
        GcsUtilV2.DEFAULT_UPLOAD_CHUNK_SIZE_BYTES);
  }

  // ---------------------------------------------------------------------------------------------
  // Behavior shared with GcsUtilV1, through a mocked java-storage client. Each test mirrors the
  // GcsUtilV1Test case it names; end-to-end parity is covered by GcsUtilIT.
  // ---------------------------------------------------------------------------------------------

  /**
   * Returns a {@link GcsUtil} backed by a real {@link GcsUtilV2} that issues every call to {@code
   * storage}. Performance metrics are off by default, so the per-operation clients of {@link
   * GcsUtilV2#storageWithHttpMetrics} resolve to this one as well.
   */
  private GcsUtil gcsUtilWithV2Storage(Storage storage) {
    return gcsUtilWithV2Storage(gcsOptions(), storage);
  }

  /** As {@link #gcsUtilWithV2Storage(Storage)}, but configured from {@code options}. */
  private GcsUtil gcsUtilWithV2Storage(GcsOptions options, Storage storage) {
    options.setProject("my_project");
    GcsUtil gcsUtil = options.getGcsUtil();
    GcsUtilV2 delegateV2 = Mockito.spy(new GcsUtilV2(options));
    Mockito.doReturn(storage).when(delegateV2).storage();
    gcsUtil.delegateV2 = delegateV2;
    return gcsUtil;
  }

  private void verifyMetricWasSet(
      String projectId, String bucketId, String method, String status, long count) {
    // Verify the metric as reported.
    HashMap<String, String> labels = new HashMap<>();
    labels.put(MonitoringInfoConstants.Labels.PTRANSFORM, "");
    labels.put(MonitoringInfoConstants.Labels.SERVICE, "Storage");
    labels.put(MonitoringInfoConstants.Labels.METHOD, method);
    labels.put(MonitoringInfoConstants.Labels.GCS_PROJECT_ID, projectId);
    labels.put(MonitoringInfoConstants.Labels.GCS_BUCKET, bucketId);
    labels.put(
        MonitoringInfoConstants.Labels.RESOURCE,
        GcpResourceIdentifiers.cloudStorageBucket(bucketId));
    labels.put(MonitoringInfoConstants.Labels.STATUS, status);

    MonitoringInfoMetricName name =
        MonitoringInfoMetricName.named(MonitoringInfoConstants.Urns.API_REQUEST_COUNT, labels);
    MetricsContainerImpl container =
        (MetricsContainerImpl) MetricsEnvironment.getProcessWideContainer();
    assertEquals(count, (long) container.getCounter(name).getCumulative());
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testGCSReadMetricsIsSet} for V2: opening a missing object records
   * a {@code not_found} request, even though V2 detects it through a lookup rather than a {@link
   * StorageException}.
   */
  @Test
  public void testV2OpenMissingObjectRecordsNotFoundMetric() {
    MetricsContainerImpl container = new MetricsContainerImpl(null);
    MetricsEnvironment.setProcessWideContainer(container);
    Storage storage = Mockito.mock(Storage.class);
    // An unstubbed get() returns null, which is how java-storage reports a missing object.
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    assertThrows(
        FileNotFoundException.class,
        () -> gcsUtil.open(GcsPath.fromComponents("testbucket", "testobject")));

    verifyMetricWasSet("my_project", "testbucket", "GcsGet", "not_found", 1);
    verifyMetricWasSet("my_project", "testbucket", "GcsGet", "ok", 0);
  }

  /**
   * An upload is finalized when its channel is closed, so a failed precondition surfaces there. V2
   * must report it as an {@link IOException}, as V1 does, rather than an unchecked {@link
   * StorageException}.
   */
  @Test
  public void testV2WriteChannelCloseTranslatesStorageException() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    WriteChannel writer = Mockito.mock(WriteChannel.class);
    StorageException preconditionFailed = new StorageException(412, "Precondition Failed");
    Mockito.doThrow(preconditionFailed).when(writer).close();
    when(storage.writer(any(BlobInfo.class), any())).thenReturn(writer);
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    WritableByteChannel channel =
        gcsUtil.create(
            GcsPath.fromComponents("testbucket", "testobject"),
            CreateOptions.builder().setExpectFileToNotExist(true).build());

    IOException thrown = assertThrows(IOException.class, channel::close);
    assertSame(preconditionFailed, thrown.getCause());
  }

  /**
   * java-storage starts the resumable upload session with a blocking request when it opens a
   * WriteChannel. create() must leave that to a background thread, as gcsio does for V1, so that
   * the caller does not wait for it.
   */
  @Test
  public void testV2CreateStartsUploadSessionInBackground() throws Exception {
    WriteChannel writer = Mockito.mock(WriteChannel.class);
    CountDownLatch release = new CountDownLatch(1);
    AtomicReference<Thread> openingThread = new AtomicReference<>();
    Storage storage = Mockito.mock(Storage.class);
    when(storage.writer(any(BlobInfo.class), any()))
        .thenAnswer(
            invocation -> {
              openingThread.set(Thread.currentThread());
              if (!release.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("the upload session was never released");
              }
              return writer;
            });
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    WritableByteChannel channel =
        gcsUtil.create(
            GcsPath.fromComponents("testbucket", "testobject"),
            CreateOptions.builder().setExpectFileToNotExist(true).build());
    assertTrue(channel.isOpen());

    release.countDown();
    channel.write(ByteBuffer.wrap(new byte[] {1, 2, 3}));
    channel.close();

    assertNotSame(Thread.currentThread(), openingThread.get());
    verify(writer).write(any(ByteBuffer.class));
    verify(writer).close();
    assertFalse(channel.isOpen());
  }

  /**
   * A failure to start the upload session surfaces on the first write, as an IOException. Close is
   * then a no-op, and later writes report the closed channel.
   */
  @Test
  public void testV2CreateReportsUploadSessionFailureOnWrite() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    when(storage.writer(any(BlobInfo.class), any()))
        .thenThrow(new StorageException(403, "Forbidden"));
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    WritableByteChannel channel =
        gcsUtil.create(
            GcsPath.fromComponents("testbucket", "testobject"),
            CreateOptions.builder().setExpectFileToNotExist(true).build());

    assertThrows(AccessDeniedException.class, () -> channel.write(ByteBuffer.wrap(new byte[] {1})));
    // The failure was already reported and there is no session to finalize, so close is a no-op.
    channel.close();
    assertFalse(channel.isOpen());
    assertThrows(
        ClosedChannelException.class, () -> channel.write(ByteBuffer.wrap(new byte[] {1})));
  }

  /** A java-storage client whose upload sessions do not start until {@code release} fires. */
  private static Storage storageWithBlockedUploadSession(
      CountDownLatch release, WriteChannel writer) {
    Storage storage = Mockito.mock(Storage.class);
    when(storage.writer(any(BlobInfo.class), any()))
        .thenAnswer(
            invocation -> {
              release.await();
              return writer;
            });
    return storage;
  }

  private static WritableByteChannel createTestObject(GcsUtil gcsUtil) throws IOException {
    return gcsUtil.create(
        GcsPath.fromComponents("testbucket", "testobject"),
        CreateOptions.builder().setExpectFileToNotExist(true).build());
  }

  /** A closed channel rejects writes itself, rather than relying on the underlying channel. */
  @Test
  public void testV2WriteAfterCloseThrowsClosedChannelException() throws IOException {
    WriteChannel writer = Mockito.mock(WriteChannel.class);
    WritableByteChannel channel = createTestObject(gcsUtilWithV2Storage(storageWritingTo(writer)));

    channel.close();

    assertThrows(
        ClosedChannelException.class, () -> channel.write(ByteBuffer.wrap(new byte[] {1})));
    verify(writer, never()).write(any(ByteBuffer.class));
  }

  /**
   * When the session fails to start and nothing was written, close reports the failure. A later
   * write must then report the closed channel, not the session failure again.
   */
  @Test
  public void testV2WriteAfterFailedCloseThrowsClosedChannelException() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    when(storage.writer(any(BlobInfo.class), any()))
        .thenThrow(new StorageException(403, "Forbidden"));
    WritableByteChannel channel = createTestObject(gcsUtilWithV2Storage(storage));

    assertThrows(AccessDeniedException.class, channel::close);

    assertFalse(channel.isOpen());
    assertThrows(
        ClosedChannelException.class, () -> channel.write(ByteBuffer.wrap(new byte[] {1})));
  }

  /**
   * An interrupt while the first write waits for the session abandons the upload. Later writes
   * report that as an IOException rather than leaking a CancellationException, and close is a
   * no-op.
   */
  @Test
  public void testV2WriteInterruptedWhileStartingSession() throws IOException {
    CountDownLatch release = new CountDownLatch(1);
    WriteChannel writer = Mockito.mock(WriteChannel.class);
    WritableByteChannel channel =
        createTestObject(gcsUtilWithV2Storage(storageWithBlockedUploadSession(release, writer)));
    try {
      Thread.currentThread().interrupt();
      assertThrows(
          InterruptedIOException.class, () -> channel.write(ByteBuffer.wrap(new byte[] {1})));
      // The interrupt is preserved for the caller.
      assertTrue(Thread.interrupted());

      assertThrows(
          InterruptedIOException.class, () -> channel.write(ByteBuffer.wrap(new byte[] {1})));
      channel.close();
      assertFalse(channel.isOpen());
      verify(writer, never()).write(any(ByteBuffer.class));
      verify(writer, never()).close();
    } finally {
      Thread.interrupted();
      release.countDown();
    }
  }

  /**
   * An interrupt while close waits for the session of an empty file is reported by close. A later
   * write must then report the closed channel.
   */
  @Test
  public void testV2CloseInterruptedWhileStartingSession() throws IOException {
    CountDownLatch release = new CountDownLatch(1);
    WriteChannel writer = Mockito.mock(WriteChannel.class);
    WritableByteChannel channel =
        createTestObject(gcsUtilWithV2Storage(storageWithBlockedUploadSession(release, writer)));
    try {
      Thread.currentThread().interrupt();
      assertThrows(InterruptedIOException.class, channel::close);
      assertTrue(Thread.interrupted());

      assertFalse(channel.isOpen());
      assertThrows(
          ClosedChannelException.class, () -> channel.write(ByteBuffer.wrap(new byte[] {1})));
      // A second close is a no-op.
      channel.close();
      verify(writer, never()).close();
    } finally {
      Thread.interrupted();
      release.countDown();
    }
  }

  /** Mirrors {@link GcsUtilV1Test#testBucketDoesNotExist} for V2. */
  @Test
  public void testV2BucketAccessibleIsFalseWhenBucketDoesNotExist() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    // An unstubbed get() returns null, which is how java-storage reports a missing bucket.
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    assertFalse(gcsUtil.bucketAccessible(GcsPath.fromComponents("testbucket", "testobject")));
  }

  /** Mirrors {@link GcsUtilV1Test#testBucketDoesNotExistBecauseOfAccessError} for V2. */
  @Test
  public void testV2BucketAccessibleIsFalseWhenAccessIsDenied() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    when(storage.get(Mockito.eq("testbucket"), any(BucketGetOption.class)))
        .thenThrow(new StorageException(403, "Forbidden"));
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    assertFalse(gcsUtil.bucketAccessible(GcsPath.fromComponents("testbucket", "testobject")));
  }

  /**
   * Any other failure (e.g. a 5xx) says nothing about whether the bucket is accessible, so it must
   * propagate rather than be reported as an inaccessible bucket, as V1 does.
   */
  @Test
  public void testV2BucketAccessiblePropagatesOtherFailures() {
    Storage storage = Mockito.mock(Storage.class);
    StorageException serverError = new StorageException(503, "Service Unavailable");
    when(storage.get(Mockito.eq("testbucket"), any(BucketGetOption.class))).thenThrow(serverError);
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    IOException thrown =
        assertThrows(
            IOException.class,
            () -> gcsUtil.bucketAccessible(GcsPath.fromComponents("testbucket", "testobject")));
    assertSame(serverError, thrown.getCause());
  }

  private static Blob mockBlob(String bucket, String object, long size) {
    Blob blob = Mockito.mock(Blob.class);
    when(blob.getBucket()).thenReturn(bucket);
    when(blob.getName()).thenReturn(object);
    when(blob.getSize()).thenReturn(size);
    return blob;
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testFileSizeNonBatch}, plus the lookups that {@code getObject} and
   * a literal {@code expand} make.
   */
  @Test
  public void testV2FileSizeAndGetObject() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    Blob blob = mockBlob("testbucket", "testobject", 1000L);
    when(storage.get(Mockito.eq("testbucket"), Mockito.eq("testobject"), any())).thenReturn(blob);
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);
    GcsPath path = GcsPath.fromComponents("testbucket", "testobject");

    assertEquals(1000, gcsUtil.fileSize(path));
    StorageObject object = gcsUtil.getObject(path);
    assertEquals("testbucket", object.getBucket());
    assertEquals("testobject", object.getName());
    assertEquals(BigInteger.valueOf(1000), object.getSize());
    assertEquals(ImmutableList.of(path), gcsUtil.expand(path));
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testFileSizeWhenFileNotFoundNonBatch} and {@link
   * GcsUtilV1Test#testNonExistentObjectReturnsEmptyResult}.
   */
  @Test
  public void testV2MissingObject() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    // An unstubbed get() returns null, which is how java-storage reports a missing object.
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);
    GcsPath path = GcsPath.fromComponents("testbucket", "testobject");

    assertThrows(FileNotFoundException.class, () -> gcsUtil.fileSize(path));
    assertThrows(FileNotFoundException.class, () -> gcsUtil.getObject(path));
    assertEquals(ImmutableList.of(), gcsUtil.expand(path));
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testAccessDeniedObjectThrowsIOException}. V1 reports a plain
   * {@link IOException}; V2 reports the more specific {@link AccessDeniedException}.
   */
  @Test
  public void testV2AccessDeniedObject() {
    Storage storage = Mockito.mock(Storage.class);
    when(storage.get(Mockito.eq("testbucket"), Mockito.eq("testobject"), any()))
        .thenThrow(new StorageException(403, "Forbidden"));
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);
    GcsPath path = GcsPath.fromComponents("testbucket", "testobject");

    assertThrows(AccessDeniedException.class, () -> gcsUtil.fileSize(path));
    assertThrows(AccessDeniedException.class, () -> gcsUtil.getObject(path));
    assertThrows(AccessDeniedException.class, () -> gcsUtil.expand(path));
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testBucketAccessible}, {@link
   * GcsUtilV1Test#testVerifyBucketAccessible} and {@link GcsUtilV1Test#testGetBucket}.
   */
  @Test
  public void testV2ExistingBucket() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    Bucket bucket = Mockito.mock(Bucket.class);
    when(bucket.getName()).thenReturn("testbucket");
    when(bucket.getProject()).thenReturn(BigInteger.valueOf(12345));
    when(storage.get(Mockito.eq("testbucket"), any())).thenReturn(bucket);
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);
    GcsPath path = GcsPath.fromComponents("testbucket", "testobject");

    assertTrue(gcsUtil.bucketAccessible(path));
    gcsUtil.verifyBucketAccessible(path);
    assertEquals("testbucket", gcsUtil.getBucket(path).getName());
    assertEquals(12345L, gcsUtil.bucketOwner(path));
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testVerifyBucketAccessibleDoesNotExist} and {@link
   * GcsUtilV1Test#testGetBucketNotExists}.
   */
  @Test
  public void testV2VerifyBucketAccessibleWhenBucketDoesNotExist() {
    Storage storage = Mockito.mock(Storage.class);
    // An unstubbed get() returns null, which is how java-storage reports a missing bucket.
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);
    GcsPath path = GcsPath.fromComponents("testbucket", "testobject");

    assertThrows(FileNotFoundException.class, () -> gcsUtil.verifyBucketAccessible(path));
    assertThrows(FileNotFoundException.class, () -> gcsUtil.getBucket(path));
    assertThrows(FileNotFoundException.class, () -> gcsUtil.bucketOwner(path));
  }

  /** Mirrors {@link GcsUtilV1Test#testVerifyBucketAccessibleAccessError}. */
  @Test
  public void testV2VerifyBucketAccessibleWhenAccessIsDenied() {
    Storage storage = Mockito.mock(Storage.class);
    when(storage.get(Mockito.eq("testbucket"), any()))
        .thenThrow(new StorageException(403, "Forbidden"));
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);
    GcsPath path = GcsPath.fromComponents("testbucket", "testobject");

    assertThrows(AccessDeniedException.class, () -> gcsUtil.verifyBucketAccessible(path));
    assertThrows(AccessDeniedException.class, () -> gcsUtil.getBucket(path));
  }

  /** A java-storage client whose uploads open {@code writer}. */
  private static Storage storageWritingTo(WriteChannel writer) {
    Storage storage = Mockito.mock(Storage.class);
    when(storage.writer(any(BlobInfo.class), any())).thenReturn(writer);
    return storage;
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testCreate}. An upload that expects no object, or finds none, may
   * only create one. Otherwise it may only replace the generation it saw, so that a concurrent
   * change fails the upload rather than being overwritten, as gcsio does for V1.
   */
  @Test
  public void testV2CreatePreconditions() throws IOException {
    GcsPath path = GcsPath.fromComponents("testbucket", "testobject");
    // Each channel is closed so that its upload session, started in the background, has been
    // opened before it is verified.

    // Expected not to exist: no lookup is made.
    Storage expectedMissing = storageWritingTo(Mockito.mock(WriteChannel.class));
    gcsUtilWithV2Storage(expectedMissing)
        .create(path, CreateOptions.builder().setExpectFileToNotExist(true).build())
        .close();
    verify(expectedMissing).writer(any(BlobInfo.class), Mockito.eq(BlobWriteOption.doesNotExist()));
    verify(expectedMissing, never()).get(anyString(), anyString(), any());

    // Looked up and missing. An unstubbed get() returns null, which is how java-storage reports a
    // missing object.
    Storage missing = storageWritingTo(Mockito.mock(WriteChannel.class));
    gcsUtilWithV2Storage(missing).create(path, CreateOptions.builder().build()).close();
    verify(missing).writer(any(BlobInfo.class), Mockito.eq(BlobWriteOption.doesNotExist()));

    // Looked up and found.
    Storage existing = storageWritingTo(Mockito.mock(WriteChannel.class));
    Blob blob = Mockito.mock(Blob.class);
    when(blob.getGeneration()).thenReturn(42L);
    when(existing.get(Mockito.eq("testbucket"), Mockito.eq("testobject"), any())).thenReturn(blob);
    gcsUtilWithV2Storage(existing).create(path, CreateOptions.builder().build()).close();
    verify(existing).writer(any(BlobInfo.class), Mockito.eq(BlobWriteOption.generationMatch(42L)));
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testUploadBufferSizeDefault} and {@link
   * GcsUtilV1Test#testUploadBufferSizeUserSpecified}: the upload chunk size comes from the create
   * options, then the pipeline options, then the default.
   */
  @Test
  public void testV2UploadChunkSize() throws IOException {
    GcsPath path = GcsPath.fromComponents("testbucket", "testobject");
    CreateOptions withSize =
        CreateOptions.builder()
            .setExpectFileToNotExist(true)
            .setUploadBufferSizeBytes(1024)
            .build();
    CreateOptions withoutSize = CreateOptions.builder().setExpectFileToNotExist(true).build();
    GcsOptions pipelineWithSize = gcsOptions();
    pipelineWithSize.setGcsUploadBufferSizeBytes(2048);

    WriteChannel writer = Mockito.mock(WriteChannel.class);
    gcsUtilWithV2Storage(pipelineWithSize, storageWritingTo(writer)).create(path, withSize).close();
    verify(writer).setChunkSize(1024);

    writer = Mockito.mock(WriteChannel.class);
    gcsUtilWithV2Storage(pipelineWithSize, storageWritingTo(writer))
        .create(path, withoutSize)
        .close();
    verify(writer).setChunkSize(2048);

    writer = Mockito.mock(WriteChannel.class);
    gcsUtilWithV2Storage(storageWritingTo(writer)).create(path, withoutSize).close();
    verify(writer).setChunkSize(GcsUtilV2.DEFAULT_UPLOAD_CHUNK_SIZE_BYTES);
  }

  /** Mirrors {@link GcsUtilV1Test#testGCSWriteMetricsIsSet}. */
  @Test
  public void testV2WriteMetricsIsSet() throws IOException {
    MetricsContainerImpl container = new MetricsContainerImpl(null);
    MetricsEnvironment.setProcessWideContainer(container);
    Storage storage = Mockito.mock(Storage.class);
    when(storage.writer(any(BlobInfo.class), any()))
        .thenThrow(new StorageException(403, "Forbidden"));
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);
    GcsPath path = GcsPath.fromComponents("testbucket", "testobject");

    // The upload session is started in the background, so its failure surfaces on close.
    WritableByteChannel channel =
        gcsUtil.create(path, CreateOptions.builder().setExpectFileToNotExist(true).build());
    assertThrows(AccessDeniedException.class, channel::close);

    verifyMetricWasSet("my_project", "testbucket", "GcsInsert", "permission_denied", 1);
    verifyMetricWasSet("my_project", "testbucket", "GcsInsert", "ok", 0);
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testCreateBucketAccessErrors}, plus the other failures that
   * callers tell apart: an existing bucket, and anything else, which keeps its cause.
   */
  @Test
  public void testV2CreateBucketErrors() {
    Storage storage = Mockito.mock(Storage.class);
    StorageException serverError = new StorageException(503, "Service Unavailable");
    when(storage.create(any(BucketInfo.class), any()))
        .thenThrow(new StorageException(403, "Forbidden"))
        .thenThrow(new StorageException(409, "Conflict"))
        .thenThrow(serverError);
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);
    com.google.api.services.storage.model.Bucket bucket =
        new com.google.api.services.storage.model.Bucket().setName("testbucket");

    assertThrows(AccessDeniedException.class, () -> gcsUtil.createBucket("my_project", bucket));
    assertThrows(
        FileAlreadyExistsException.class, () -> gcsUtil.createBucket("my_project", bucket));
    IOException thrown =
        assertThrows(IOException.class, () -> gcsUtil.createBucket("my_project", bucket));
    assertSame(serverError, thrown.getCause());
  }

  /** A batched request whose result is {@code value}, or {@code error} if one is given. */
  @SuppressWarnings("unchecked")
  private static <T> StorageBatchResult<T> batchResult(
      @Nullable T value, @Nullable StorageException error) {
    StorageBatchResult<T> result = Mockito.mock(StorageBatchResult.class);
    if (error != null) {
      when(result.get()).thenThrow(error);
    } else {
      when(result.get()).thenReturn(value);
    }
    return result;
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testGetObjects} and {@link
   * GcsUtilV1Test#testGetObjectsWithException}: the lookups are sent in one batch, and each path
   * gets its own result, so a missing or forbidden object doesn't fail the others.
   */
  @Test
  public void testV2GetObjectsWithMixedResults() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    StorageBatch batch = Mockito.mock(StorageBatch.class);
    when(storage.batch()).thenReturn(batch);
    StorageBatchResult<Blob> found = batchResult(mockBlob("testbucket", "found", 10L), null);
    StorageBatchResult<Blob> missing = batchResult(null, null);
    StorageBatchResult<Blob> forbidden = batchResult(null, new StorageException(403, "Forbidden"));
    StorageBatchResult<Blob> transientError =
        batchResult(null, new StorageException(503, "Service Unavailable"));
    Blob recovered = mockBlob("testbucket", "transient", 20L);
    when(batch.get(Mockito.eq("testbucket"), Mockito.eq("found"), any())).thenReturn(found);
    when(batch.get(Mockito.eq("testbucket"), Mockito.eq("missing"), any())).thenReturn(missing);
    when(batch.get(Mockito.eq("testbucket"), Mockito.eq("forbidden"), any())).thenReturn(forbidden);
    when(batch.get(Mockito.eq("testbucket"), Mockito.eq("transient"), any()))
        .thenReturn(transientError);
    when(storage.get(Mockito.eq("testbucket"), Mockito.eq("transient"), any()))
        .thenReturn(recovered);
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    List<StorageObjectOrIOException> results =
        gcsUtil.getObjects(
            ImmutableList.of(
                GcsPath.fromComponents("testbucket", "found"),
                GcsPath.fromComponents("testbucket", "missing"),
                GcsPath.fromComponents("testbucket", "forbidden"),
                GcsPath.fromComponents("testbucket", "transient")));

    assertEquals(4, results.size());
    assertEquals("found", results.get(0).storageObject().getName());
    assertEquals(BigInteger.valueOf(10), results.get(0).storageObject().getSize());
    assertTrue(results.get(1).ioException() instanceof FileNotFoundException);
    assertTrue(results.get(2).ioException() instanceof AccessDeniedException);
    assertEquals("transient", results.get(3).storageObject().getName());
    assertEquals(BigInteger.valueOf(20), results.get(3).storageObject().getSize());
    verify(storage).batch();
    verify(batch).submit();
    verify(storage).get(Mockito.eq("testbucket"), Mockito.eq("transient"), any());
  }

  @Test
  public void testV2GetObjectsSinglePathBypassesBatch() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    Blob singleBlob = mockBlob("testbucket", "single", 42L);
    when(storage.get(Mockito.eq("testbucket"), Mockito.eq("single"), any())).thenReturn(singleBlob);
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    List<StorageObjectOrIOException> results =
        gcsUtil.getObjects(ImmutableList.of(GcsPath.fromComponents("testbucket", "single")));

    assertEquals(1, results.size());
    assertEquals("single", results.get(0).storageObject().getName());
    assertEquals(BigInteger.valueOf(42), results.get(0).storageObject().getSize());
    verify(storage, never()).batch();
    verify(storage).get(Mockito.eq("testbucket"), Mockito.eq("single"), any());
  }

  @Test
  public void testV2GetObjectsRetriesBatchSubmitRetryableErrorAndTranslatesNonRetryable()
      throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    StorageBatch retryableBatch = Mockito.mock(StorageBatch.class);
    when(storage.batch()).thenReturn(retryableBatch);
    Mockito.doThrow(new StorageException(503, "Service Unavailable")).when(retryableBatch).submit();
    Blob firstBlob = mockBlob("testbucket", "first", 10L);
    when(storage.get(Mockito.eq("testbucket"), Mockito.eq("first"), any())).thenReturn(firstBlob);
    when(storage.get(Mockito.eq("testbucket"), Mockito.eq("missing"), any())).thenReturn(null);
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    List<StorageObjectOrIOException> results =
        gcsUtil.getObjects(
            ImmutableList.of(
                GcsPath.fromComponents("testbucket", "first"),
                GcsPath.fromComponents("testbucket", "missing")));

    assertEquals(2, results.size());
    assertEquals("first", results.get(0).storageObject().getName());
    assertTrue(results.get(1).ioException() instanceof FileNotFoundException);

    Storage nonRetryableStorage = Mockito.mock(Storage.class);
    StorageBatch nonRetryableBatch = Mockito.mock(StorageBatch.class);
    when(nonRetryableStorage.batch()).thenReturn(nonRetryableBatch);
    Mockito.doThrow(new StorageException(403, "Forbidden")).when(nonRetryableBatch).submit();
    assertThrows(
        AccessDeniedException.class,
        () ->
            gcsUtilWithV2Storage(nonRetryableStorage)
                .getObjects(
                    ImmutableList.of(
                        GcsPath.fromComponents("testbucket", "a"),
                        GcsPath.fromComponents("testbucket", "b"))));
  }

  /** A java-storage client whose batched deletes in "testbucket" report {@code results}. */
  private static Storage storageDeleting(Map<String, StorageBatchResult<Boolean>> results) {
    Storage storage = Mockito.mock(Storage.class);
    StorageBatch batch = Mockito.mock(StorageBatch.class);
    when(storage.batch()).thenReturn(batch);
    results.forEach(
        (object, result) ->
            when(batch.delete(Mockito.eq("testbucket"), Mockito.eq(object), any()))
                .thenReturn(result));
    return storage;
  }

  /**
   * Mirrors {@link GcsUtilV1Test#testRemoveWhenFileNotFound}: the legacy remove skips a missing
   * object, as V1 does, and it fails only when asked to. Any other failure is thrown rather than
   * being mistaken for a missing object.
   */
  @Test
  public void testV2RemoveWithMixedResults() throws IOException {
    GcsPath deleted = GcsPath.fromComponents("testbucket", "deleted");
    GcsPath missing = GcsPath.fromComponents("testbucket", "missing");
    GcsPath forbidden = GcsPath.fromComponents("testbucket", "forbidden");

    // java-storage reports a missing object as a delete that returned false.
    GcsUtil skippingMissing =
        gcsUtilWithV2Storage(
            storageDeleting(
                ImmutableMap.of(
                    "deleted", batchResult(true, null), "missing", batchResult(false, null))));
    skippingMissing.remove(ImmutableList.of(deleted.toString(), missing.toString()));

    GcsUtil failingOnMissing =
        gcsUtilWithV2Storage(
            storageDeleting(
                ImmutableMap.of(
                    "deleted", batchResult(true, null), "missing", batchResult(false, null))));
    assertThrows(
        FileNotFoundException.class,
        () ->
            failingOnMissing.remove(
                ImmutableList.of(deleted, missing), GcsUtilV2.MissingStrategy.FAIL_IF_MISSING));

    GcsUtil withForbidden =
        gcsUtilWithV2Storage(
            storageDeleting(
                ImmutableMap.of(
                    "deleted", batchResult(true, null),
                    "missing", batchResult(false, null),
                    "forbidden", batchResult(null, new StorageException(403, "Forbidden")))));
    assertThrows(
        AccessDeniedException.class,
        () ->
            withForbidden.remove(
                ImmutableList.of(deleted.toString(), missing.toString(), forbidden.toString())));

    GcsPath transientError = GcsPath.fromComponents("testbucket", "transient");
    Storage retryStorage =
        storageDeleting(
            ImmutableMap.of(
                "deleted",
                batchResult(true, null),
                "transient",
                batchResult(null, new StorageException(503, "Service Unavailable"))));
    when(retryStorage.delete(BlobId.of("testbucket", "transient"))).thenReturn(true);
    gcsUtilWithV2Storage(retryStorage)
        .remove(ImmutableList.of(deleted.toString(), transientError.toString()));
    verify(retryStorage).delete(BlobId.of("testbucket", "transient"));
  }

  private static List<GcsPath> testPaths(int count) {
    List<GcsPath> paths = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      paths.add(GcsPath.fromComponents("testbucket", "object" + i));
    }
    return paths;
  }

  /**
   * A java-storage client that returns a new batch per call, whose requests all succeed. {@code
   * onSubmit} runs in place of sending a batch and is given the names of the batch's objects.
   */
  private static Storage storageWithBatches(Consumer<List<String>> onSubmit) {
    Storage storage = Mockito.mock(Storage.class);
    StorageBatchResult<Boolean> deleted = batchResult(true, null);
    when(storage.batch())
        .thenAnswer(
            unused -> {
              List<String> objects = new ArrayList<>();
              StorageBatch batch = Mockito.mock(StorageBatch.class);
              when(batch.delete(anyString(), anyString()))
                  .thenAnswer(
                      invocation -> {
                        objects.add(invocation.getArgument(1));
                        return deleted;
                      });
              when(batch.get(anyString(), anyString()))
                  .thenAnswer(
                      invocation -> {
                        String object = invocation.getArgument(1);
                        objects.add(object);
                        return batchResult(mockBlob("testbucket", object, 1L), null);
                      });
              Mockito.doAnswer(
                      invocation -> {
                        onSubmit.accept(objects);
                        return null;
                      })
                  .when(batch)
                  .submit();
              return batch;
            });
    return storage;
  }

  /** Waits for {@code latch} to reach zero, which takes other batches running at the same time. */
  private static void awaitOtherBatches(CountDownLatch latch) {
    assertTrue(
        "batches did not overlap",
        Uninterruptibles.awaitUninterruptibly(latch, 30, TimeUnit.SECONDS));
  }

  /** Every batch blocks until all have been submitted, so this only passes if they overlap. */
  @Test
  public void testV2RemoveSubmitsBatchesConcurrently() throws IOException {
    MetricsContainerImpl container = new MetricsContainerImpl("step");
    MetricsEnvironment.setCurrentContainer(container);
    CountDownLatch allSubmitted = new CountDownLatch(3);
    Queue<String> removed = new ConcurrentLinkedQueue<>();
    Queue<MetricsContainer> containers = new ConcurrentLinkedQueue<>();
    Storage storage =
        storageWithBatches(
            objects -> {
              allSubmitted.countDown();
              awaitOtherBatches(allSubmitted);
              removed.addAll(objects);
              containers.add(MetricsEnvironment.getCurrentContainer());
            });
    List<GcsPath> paths = testPaths(250);

    gcsUtilWithV2Storage(storage).remove(paths, GcsUtilV2.MissingStrategy.FAIL_IF_MISSING);

    verify(storage, Mockito.times(3)).batch();
    assertEquals(250, removed.size());
    assertEquals(
        paths.stream().map(GcsPath::getObject).collect(Collectors.toSet()), new HashSet<>(removed));
    // The batches report to the caller's container even though they run on other threads.
    assertEquals(ImmutableList.of(container, container, container), new ArrayList<>(containers));
  }

  /** The batches finish in reverse order here, but the results must follow the paths. */
  @Test
  public void testV2GetObjectsSubmitsBatchesConcurrentlyInOrder() throws IOException {
    CountDownLatch secondDone = new CountDownLatch(1);
    CountDownLatch thirdDone = new CountDownLatch(1);
    Storage storage =
        storageWithBatches(
            objects -> {
              if (objects.contains("object0")) {
                awaitOtherBatches(secondDone);
              } else if (objects.contains("object100")) {
                awaitOtherBatches(thirdDone);
                secondDone.countDown();
              } else {
                thirdDone.countDown();
              }
            });
    List<GcsPath> paths = testPaths(250);

    List<StorageObjectOrIOException> results = gcsUtilWithV2Storage(storage).getObjects(paths);

    assertEquals(
        paths.stream().map(GcsPath::getObject).collect(Collectors.toList()),
        results.stream().map(r -> r.storageObject().getName()).collect(Collectors.toList()));
  }

  /**
   * A transient failure of the whole batch request is retried per object, unless a missing object
   * must be reported: the failed request may itself have deleted it.
   */
  @Test
  public void testV2RemoveHandlesBatchSubmitFailure() throws IOException {
    Storage storage =
        storageWithBatches(
            objects -> {
              throw new StorageException(503, "Service Unavailable");
            });
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);

    gcsUtil.remove(testPaths(2), GcsUtilV2.MissingStrategy.SKIP_IF_MISSING);
    verify(storage).delete(BlobId.of("testbucket", "object0"));
    verify(storage).delete(BlobId.of("testbucket", "object1"));

    IOException thrown =
        assertThrows(
            IOException.class,
            () -> gcsUtil.remove(testPaths(2), GcsUtilV2.MissingStrategy.FAIL_IF_MISSING));
    assertTrue(thrown.getCause() instanceof StorageException);
    verify(storage, Mockito.times(2)).delete(any(BlobId.class));
  }

  /**
   * java-storage cannot batch rewrites, so V2 issues the files of a rename concurrently. Every
   * rewrite here blocks until all of them have started, which only happens if they overlap.
   */
  @Test
  public void testV2RenameRewritesFilesConcurrently() throws IOException {
    int numFiles = 4;
    CountDownLatch allStarted = new CountDownLatch(numFiles);
    Storage storage = Mockito.mock(Storage.class);
    when(storage.copy(any(CopyRequest.class)))
        .thenAnswer(
            invocation -> {
              allStarted.countDown();
              assertTrue("rewrites did not overlap", allStarted.await(30, TimeUnit.SECONDS));
              return Mockito.mock(CopyWriter.class);
            });
    when(storage.delete(any(BlobId.class))).thenReturn(true);
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);
    List<String> srcs = new ArrayList<>();
    List<String> dsts = new ArrayList<>();
    for (int i = 0; i < numFiles; i++) {
      srcs.add("gs://testbucket/src" + i);
      dsts.add("gs://testbucket/dst" + i);
    }

    gcsUtil.rename(srcs, dsts);

    verify(storage, Mockito.times(numFiles)).copy(any(CopyRequest.class));
    for (int i = 0; i < numFiles; i++) {
      verify(storage).delete(BlobId.of("testbucket", "src" + i));
    }
  }

  /**
   * Running the files concurrently must not change what a rename reports: a missing source is
   * skipped or fails depending on IGNORE_MISSING_FILES, and other failures keep their type.
   */
  @Test
  public void testV2RenameFailuresAreReportedPerFile() throws IOException {
    Storage storage = Mockito.mock(Storage.class);
    when(storage.copy(any(CopyRequest.class)))
        .thenAnswer(
            invocation -> {
              String source = invocation.<CopyRequest>getArgument(0).getSource().getName();
              if (source.equals("missing")) {
                throw new StorageException(404, "Not Found");
              }
              if (source.equals("forbidden")) {
                throw new StorageException(403, "Forbidden");
              }
              return Mockito.mock(CopyWriter.class);
            });
    GcsUtil gcsUtil = gcsUtilWithV2Storage(storage);
    List<String> okAndMissing = ImmutableList.of("gs://testbucket/ok", "gs://testbucket/missing");
    List<String> okAndMissingDsts =
        ImmutableList.of("gs://testbucket/ok.bak", "gs://testbucket/missing.bak");

    gcsUtil.rename(okAndMissing, okAndMissingDsts, StandardMoveOptions.IGNORE_MISSING_FILES);
    assertThrows(FileNotFoundException.class, () -> gcsUtil.rename(okAndMissing, okAndMissingDsts));
    assertThrows(
        AccessDeniedException.class,
        () ->
            gcsUtil.rename(
                ImmutableList.of("gs://testbucket/ok", "gs://testbucket/forbidden"),
                ImmutableList.of("gs://testbucket/ok.bak", "gs://testbucket/forbidden.bak"),
                StandardMoveOptions.IGNORE_MISSING_FILES));
  }

  /**
   * When a file fails, the ones that have not started are cancelled, and the ones in flight finish
   * before the call returns. Batches of gets and deletes run through the same code.
   */
  @Test
  public void testV2RenameStopsAtFirstFailure() {
    AtomicInteger started = new AtomicInteger();
    AtomicInteger finished = new AtomicInteger();
    Storage storage = Mockito.mock(Storage.class);
    when(storage.copy(any(CopyRequest.class)))
        .thenAnswer(
            invocation -> {
              started.incrementAndGet();
              if (invocation.<CopyRequest>getArgument(0).getSource().getName().equals("object0")) {
                throw new StorageException(403, "Forbidden");
              }
              Thread.sleep(50);
              finished.incrementAndGet();
              return Mockito.mock(CopyWriter.class);
            });
    GcsOptions options = gcsOptions();
    options.setGcsMaxConcurrentRewrites(2);
    GcsUtil gcsUtil = gcsUtilWithV2Storage(options, storage);
    List<String> srcs = testPaths(100).stream().map(GcsPath::toString).collect(Collectors.toList());
    List<String> dsts = srcs.stream().map(src -> src + ".bak").collect(Collectors.toList());

    assertThrows(AccessDeniedException.class, () -> gcsUtil.rename(srcs, dsts));

    assertTrue("all files were started", started.get() < srcs.size());
    assertEquals(started.get() - 1, finished.get());
  }
}
