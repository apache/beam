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
package org.apache.beam.runners.dataflow.worker.windmill.client.grpc;

import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import com.google.common.collect.Iterables;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.beam.runners.dataflow.worker.windmill.CloudWindmillServiceV1Alpha1Grpc;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.ComputationWorkItemMetadata;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.StreamingGetWorkResponseChunk;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WorkItem;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillConnection;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillEndpoints.Endpoint;
import org.apache.beam.runners.dataflow.worker.windmill.client.TriggeredScheduledExecutorService;
import org.apache.beam.runners.dataflow.worker.windmill.client.commits.WorkCommitter;
import org.apache.beam.runners.dataflow.worker.windmill.client.getdata.GetDataClient;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.observers.StreamObserverFactory;
import org.apache.beam.runners.dataflow.worker.windmill.work.WorkItemScheduler;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudget;
import org.apache.beam.runners.dataflow.worker.windmill.work.refresh.HeartbeatSender;
import org.apache.beam.sdk.util.BackOff;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ManagedChannel;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Server;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Status;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.inprocess.InProcessChannelBuilder;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.inprocess.InProcessServerBuilder;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.StreamObserver;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.testing.GrpcCleanupRule;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.util.MutableHandlerRegistry;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class GrpcDirectGetWorkStreamTest {

  private static final WorkItemScheduler NO_OP_WORK_ITEM_SCHEDULER =
      (workItem,
          serializedWorkItemSize,
          watermarks,
          processingContext,
          drainMode,
          appliedFinalizeIds,
          getWorkStreamLatencies) -> {};
  private static final Windmill.JobHeader TEST_JOB_HEADER =
      Windmill.JobHeader.newBuilder()
          .setClientId(1L)
          .setJobId("test_job")
          .setWorkerId("test_worker")
          .setProjectId("test_project")
          .build();
  private static final String FAKE_SERVER_NAME = "Fake server for GrpcDirectGetWorkStreamTest";
  @Rule public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();
  private final MutableHandlerRegistry serviceRegistry = new MutableHandlerRegistry();

  @Rule
  public transient Timeout globalTimeout =
      Timeout.builder().withTimeout(10, TimeUnit.MINUTES).withLookingForStuckThread(true).build();

  private ManagedChannel inProcessChannel;
  private GrpcDirectGetWorkStream stream;

  private static Windmill.StreamingGetWorkRequestExtension extension(GetWorkBudget budget) {
    return Windmill.StreamingGetWorkRequestExtension.newBuilder()
        .setMaxItems(budget.items())
        .setMaxBytes(budget.bytes())
        .build();
  }

  private static void assertHeader(
      Windmill.StreamingGetWorkRequest getWorkRequest, GetWorkBudget expectedInitialBudget) {
    assertTrue(getWorkRequest.hasRequest());
    assertFalse(getWorkRequest.hasRequestExtension());
    assertThat(getWorkRequest.getRequest())
        .isEqualTo(
            Windmill.GetWorkRequest.newBuilder()
                .setClientId(TEST_JOB_HEADER.getClientId())
                .setJobId(TEST_JOB_HEADER.getJobId())
                .setProjectId(TEST_JOB_HEADER.getProjectId())
                .setWorkerId(TEST_JOB_HEADER.getWorkerId())
                .setMaxItems(expectedInitialBudget.items())
                .setMaxBytes(expectedInitialBudget.bytes())
                .build());
  }

  @Before
  public void setUp() throws IOException {
    Server server =
        InProcessServerBuilder.forName(FAKE_SERVER_NAME)
            .fallbackHandlerRegistry(serviceRegistry)
            .directExecutor()
            .build()
            .start();

    inProcessChannel =
        grpcCleanup.register(
            InProcessChannelBuilder.forName(FAKE_SERVER_NAME).directExecutor().build());
    grpcCleanup.register(server);
    grpcCleanup.register(inProcessChannel);
  }

  @After
  public void cleanUp() {
    if (stream != null) {
      stream.shutdown();
    }
    inProcessChannel.shutdownNow();
  }

  private GrpcDirectGetWorkStream createGetWorkStream(
      GetWorkStreamTestStub testStub,
      GetWorkBudget initialGetWorkBudget,
      WorkItemScheduler workItemScheduler) {
    serviceRegistry.addService(testStub);
    GrpcDirectGetWorkStream getWorkStream =
        (GrpcDirectGetWorkStream)
            GrpcWindmillStreamFactory.of(TEST_JOB_HEADER)
                .build()
                .createDirectGetWorkStream(
                    WindmillConnection.builder()
                        .setStubSupplier(
                            () -> CloudWindmillServiceV1Alpha1Grpc.newStub(inProcessChannel))
                        .build(),
                    Windmill.GetWorkRequest.newBuilder()
                        .setClientId(TEST_JOB_HEADER.getClientId())
                        .setJobId(TEST_JOB_HEADER.getJobId())
                        .setProjectId(TEST_JOB_HEADER.getProjectId())
                        .setWorkerId(TEST_JOB_HEADER.getWorkerId())
                        .setMaxItems(initialGetWorkBudget.items())
                        .setMaxBytes(initialGetWorkBudget.bytes())
                        .build(),
                    mock(HeartbeatSender.class),
                    mock(GetDataClient.class),
                    mock(WorkCommitter.class),
                    workItemScheduler);
    getWorkStream.start();
    return getWorkStream;
  }

  private Windmill.StreamingGetWorkResponseChunk createResponse(Windmill.WorkItem... workItems) {
    return createResponse(
        Arrays.stream(workItems).map(WorkItem::toByteString).collect(Collectors.toList()), 0);
  }

  private Windmill.StreamingGetWorkResponseChunk createResponse(
      List<ByteString> workItemChunks, int remainingBytes) {
    StreamingGetWorkResponseChunk.Builder builder =
        StreamingGetWorkResponseChunk.newBuilder()
            .setStreamId(1L)
            .setComputationMetadata(
                ComputationWorkItemMetadata.newBuilder()
                    .setComputationId("compId")
                    .setInputDataWatermark(1L)
                    .setDependentRealtimeInputWatermark(1L)
                    .build());
    for (ByteString workItemChunk : workItemChunks) {
      builder.addSerializedWorkItem(workItemChunk);
    }
    return builder.setRemainingBytesForWorkItem(remainingBytes).build();
  }

  @Test
  public void testSetBudget_computesAndSendsCorrectExtension_noExistingBudget()
      throws InterruptedException {
    int expectedRequests = 2;
    CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
    TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
    GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
    stream = createGetWorkStream(testStub, GetWorkBudget.noBudget(), NO_OP_WORK_ITEM_SCHEDULER);
    GetWorkBudget newBudget = GetWorkBudget.builder().setItems(10).setBytes(10).build();
    stream.setBudget(newBudget);

    assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));

    // Header and extension.
    assertThat(requestObserver.sent()).hasSize(expectedRequests);
    assertHeader(requestObserver.sent().get(0), GetWorkBudget.noBudget());
    assertThat(Iterables.getLast(requestObserver.sent()).getRequestExtension())
        .isEqualTo(extension(newBudget));
  }

  @Test
  public void testSetBudget_computesAndSendsCorrectExtension_existingBudget()
      throws InterruptedException {
    int expectedRequests = 2;
    CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
    TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
    GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
    GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(10).setBytes(10).build();
    stream = createGetWorkStream(testStub, initialBudget, NO_OP_WORK_ITEM_SCHEDULER);
    GetWorkBudget newBudget = GetWorkBudget.builder().setItems(100).setBytes(100).build();
    stream.setBudget(newBudget);
    GetWorkBudget diff = newBudget.subtract(initialBudget);

    assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));

    List<Windmill.StreamingGetWorkRequest> requests = requestObserver.sent();
    // Header and extension.
    assertThat(requests).hasSize(expectedRequests);
    assertHeader(requests.get(0), initialBudget);
    assertThat(Iterables.getLast(requests).getRequestExtension()).isEqualTo(extension(diff));
  }

  @Test
  public void testSetBudget_doesNotSendExtensionIfOutstandingBudgetHigh()
      throws InterruptedException {
    int expectedRequests = 1;
    CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
    TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
    GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
    GetWorkBudget initialBudget =
        GetWorkBudget.builder().setItems(Long.MAX_VALUE).setBytes(Long.MAX_VALUE).build();
    stream = createGetWorkStream(testStub, initialBudget, NO_OP_WORK_ITEM_SCHEDULER);
    stream.setBudget(GetWorkBudget.builder().setItems(10).setBytes(10).build());

    assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));

    List<Windmill.StreamingGetWorkRequest> requests = requestObserver.sent();
    // Assert that the extension was never sent, only the header.
    assertThat(requests).hasSize(expectedRequests);
    assertHeader(Iterables.getOnlyElement(requests), initialBudget);
  }

  @Test
  public void testSetBudget_doesNothingIfStreamShutdown() throws InterruptedException {
    int expectedRequests = 1;
    CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
    TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
    GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
    stream = createGetWorkStream(testStub, GetWorkBudget.noBudget(), NO_OP_WORK_ITEM_SCHEDULER);
    stream.shutdown();
    stream.setBudget(
        GetWorkBudget.builder().setItems(Long.MAX_VALUE).setBytes(Long.MAX_VALUE).build());

    assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));

    List<Windmill.StreamingGetWorkRequest> requests = requestObserver.sent();
    // Assert that the extension was never sent, only the header.
    assertThat(requests).hasSize(1);
    assertHeader(Iterables.getOnlyElement(requests), GetWorkBudget.noBudget());
  }

  @Test
  public void testConsumedWorkItem_computesAndSendsCorrectExtension() throws InterruptedException {
    int expectedRequests = 2;
    CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
    TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
    GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
    GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(1).setBytes(100).build();
    Set<Windmill.WorkItem> scheduledWorkItems = new HashSet<>();
    stream =
        createGetWorkStream(
            testStub,
            initialBudget,
            (work,
                serializedWorkItemSize,
                watermarks,
                processingContext,
                drainMode,
                appliedFinalizeIds,
                getWorkStreamLatencies) -> {
              scheduledWorkItems.add(work);
            });
    Windmill.WorkItem workItem =
        Windmill.WorkItem.newBuilder()
            .setKey(ByteString.copyFromUtf8("somewhat_long_key"))
            .setWorkToken(1L)
            .setShardingKey(1L)
            .setCacheToken(1L)
            .build();

    testStub.injectResponse(createResponse(workItem));

    assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));

    assertThat(scheduledWorkItems).containsExactly(workItem);
    List<Windmill.StreamingGetWorkRequest> requests = requestObserver.sent();
    long inFlightBytes = initialBudget.bytes() - workItem.getSerializedSize();

    assertThat(requests).hasSize(expectedRequests);
    assertHeader(requests.get(0), initialBudget);
    assertThat(Iterables.getLast(requests).getRequestExtension())
        .isEqualTo(
            extension(
                GetWorkBudget.builder()
                    .setItems(1)
                    .setBytes(initialBudget.bytes() - inFlightBytes)
                    .build()));
  }

  @Test
  public void testConsumedWorkItem_doesNotSendExtensionIfOutstandingBudgetHigh()
      throws InterruptedException {
    int expectedRequests = 1;
    CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
    TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
    GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
    Set<Windmill.WorkItem> scheduledWorkItems = new HashSet<>();
    GetWorkBudget initialBudget =
        GetWorkBudget.builder().setItems(Long.MAX_VALUE).setBytes(Long.MAX_VALUE).build();
    stream =
        createGetWorkStream(
            testStub,
            initialBudget,
            (work,
                serializedWorkItemSize,
                watermarks,
                processingContext,
                drainMode,
                appliedFinalizeIds,
                getWorkStreamLatencies) -> scheduledWorkItems.add(work));
    Windmill.WorkItem workItem =
        Windmill.WorkItem.newBuilder()
            .setKey(ByteString.copyFromUtf8("somewhat_long_key"))
            .setWorkToken(1L)
            .setShardingKey(1L)
            .setCacheToken(1L)
            .build();

    testStub.injectResponse(createResponse(workItem));

    assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));

    assertThat(scheduledWorkItems).containsExactly(workItem);
    List<Windmill.StreamingGetWorkRequest> requests = requestObserver.sent();

    // Assert that the extension was never sent, only the header.
    assertThat(requests).hasSize(expectedRequests);
    assertHeader(Iterables.getOnlyElement(requests), initialBudget);
  }

  @Test
  public void testConsumedWorkItems() throws InterruptedException {
    int expectedRequests = 2;
    CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
    TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
    GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
    GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(2).setBytes(100).build();
    Set<Windmill.WorkItem> scheduledWorkItems = new HashSet<>();
    stream =
        createGetWorkStream(
            testStub,
            initialBudget,
            (work,
                serializedWorkItemSize,
                watermarks,
                processingContext,
                drainMode,
                appliedFinalizeIds,
                getWorkStreamLatencies) -> {
              scheduledWorkItems.add(work);
            });
    Windmill.WorkItem workItem1 =
        Windmill.WorkItem.newBuilder()
            .setKey(ByteString.copyFromUtf8("somewhat_long_key1"))
            .setWorkToken(1L)
            .setShardingKey(1L)
            .setCacheToken(1L)
            .build();
    Windmill.WorkItem workItem2 =
        Windmill.WorkItem.newBuilder()
            .setKey(ByteString.copyFromUtf8("somewhat_long_key2"))
            .setWorkToken(2L)
            .setShardingKey(2L)
            .setCacheToken(2L)
            .build();

    testStub.injectResponse(createResponse(workItem1, workItem2));

    assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));

    assertThat(scheduledWorkItems).containsExactly(workItem1, workItem2);
  }

  @Test
  public void testConsumedWorkItems_itemsSplitAcrossResponses() throws InterruptedException {
    // We send all the responses on the first request. We don't care if there are additional
    // requests.
    int expectedRequests = 1;
    CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
    TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
    GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
    GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(3).setBytes(100).build();
    Set<Windmill.WorkItem> scheduledWorkItems = new HashSet<>();
    stream =
        createGetWorkStream(
            testStub,
            initialBudget,
            (work,
                serializedWorkItemSize,
                watermarks,
                processingContext,
                drainMode,
                appliedFinalizeIds,
                getWorkStreamLatencies) -> {
              scheduledWorkItems.add(work);
            });
    Windmill.WorkItem workItem1 =
        Windmill.WorkItem.newBuilder()
            .setKey(ByteString.copyFromUtf8("somewhat_long_key1"))
            .setWorkToken(1L)
            .setShardingKey(1L)
            .setCacheToken(1L)
            .build();
    Windmill.WorkItem workItem2 =
        Windmill.WorkItem.newBuilder()
            .setKey(ByteString.copyFromUtf8("somewhat_long_key2"))
            .setWorkToken(2L)
            .setShardingKey(2L)
            .setCacheToken(2L)
            .build();
    Windmill.WorkItem workItem3 =
        Windmill.WorkItem.newBuilder()
            .setKey(ByteString.copyFromUtf8("somewhat_long_key3"))
            .setWorkToken(3L)
            .setShardingKey(3L)
            .setCacheToken(3L)
            .build();

    List<ByteString> chunks1 = new ArrayList<>();
    List<ByteString> chunks2 = new ArrayList<>();
    List<ByteString> chunks3 = new ArrayList<>();
    chunks1.add(workItem1.toByteString());
    ByteString bytes = workItem2.toByteString();
    int third = bytes.size() / 3;
    chunks1.add(bytes.substring(0, third));

    chunks2.add(bytes.substring(third, 2 * third));
    chunks3.add(bytes.substring(2 * third));

    chunks3.add(workItem3.toByteString());

    assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));

    testStub.injectResponse(createResponse(chunks1, bytes.size() - third));
    testStub.injectResponse(createResponse(chunks2, bytes.size() - 2 * third));
    testStub.injectResponse(createResponse(chunks3, 0));

    assertThat(scheduledWorkItems).containsExactly(workItem1, workItem2, workItem3);
  }

  @Test
  public void testSetBudget_rapidUpdatesBeforeAsyncSend_doesNotExceedMaxBudget()
      throws InterruptedException {
    DeferrableScheduledExecutorService executor = new DeferrableScheduledExecutorService();
    try {
      int expectedRequests = 3;
      CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
      TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
      GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
      serviceRegistry.addService(testStub);
      stream =
          createDirectGetWorkStream(
              GetWorkBudget.noBudget(), NO_OP_WORK_ITEM_SCHEDULER, executor, Duration.ZERO);
      stream.start();

      // Defer async sender tasks so rapid updates queue up before any extension is sent.
      executor.deferring = true;
      stream.setBudget(GetWorkBudget.builder().setItems(10).setBytes(100).build());
      stream.setBudget(GetWorkBudget.builder().setItems(20).setBytes(200).build());
      stream.setBudget(GetWorkBudget.builder().setItems(30).setBytes(300).build());
      executor.deferring = false;
      executor.drainDeferred();

      assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));

      List<Windmill.StreamingGetWorkRequest> requests = requestObserver.sent();
      assertThat(requests).hasSize(expectedRequests);
      assertHeader(requests.get(0), GetWorkBudget.noBudget());
      assertThat(requests.get(1).hasRequestExtension()).isTrue();
      assertThat(requests.get(2).hasRequestExtension()).isTrue();
      // Extensions sent across all updates must sum to the 30/300 target without double-counting.
      long totalExtensionItems =
          requests.stream().skip(1).mapToLong(r -> r.getRequestExtension().getMaxItems()).sum();
      long totalExtensionBytes =
          requests.stream().skip(1).mapToLong(r -> r.getRequestExtension().getMaxBytes()).sum();
      assertThat(totalExtensionItems).isEqualTo(30L);
      assertThat(totalExtensionBytes).isEqualTo(300L);
    } finally {
      shutdownStreamAndExecutor(executor);
    }
  }

  @Test
  public void testConsumedWorkItems_batchedChunkDoesNotOverRequestBudget()
      throws InterruptedException {
    DeferrableScheduledExecutorService executor = new DeferrableScheduledExecutorService();
    try {
      int expectedRequests = 3;
      CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
      TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
      GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
      GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(4).setBytes(1000).build();
      Set<Windmill.WorkItem> scheduledWorkItems = Collections.synchronizedSet(new HashSet<>());
      serviceRegistry.addService(testStub);
      stream =
          createDirectGetWorkStream(
              initialBudget,
              (work,
                  serializedWorkItemSize,
                  watermarks,
                  processingContext,
                  drainMode,
                  appliedFinalizeIds,
                  getWorkStreamLatencies) -> scheduledWorkItems.add(work),
              executor,
              Duration.ZERO);
      stream.start();

      Windmill.WorkItem workItem1 = createWorkItem("somewhat_long_key1", 1L);
      Windmill.WorkItem workItem2 = createWorkItem("somewhat_long_key2", 2L);
      Windmill.WorkItem workItem3 = createWorkItem("somewhat_long_key3", 3L);

      // Inject 3 of 4 items in a single response while async sends are deferred. Per-chunk
      // accounting brings in-flight items to 1 (< 50% of 4) and records a single +3 extension
      // refilling back up to initialBudget.
      executor.deferring = true;
      testStub.injectResponse(createResponse(workItem1, workItem2, workItem3));

      // Raise max budget before queued sends execute; delta must reflect the +3 extension already
      // recorded for the chunk (so only finalBudget - initialBudget is requested).
      GetWorkBudget finalBudget = GetWorkBudget.builder().setItems(10).setBytes(2000).build();
      stream.setBudget(finalBudget);
      executor.deferring = false;
      executor.drainDeferred();

      assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));
      assertThat(scheduledWorkItems).containsExactly(workItem1, workItem2, workItem3);

      List<Windmill.StreamingGetWorkRequest> requests = requestObserver.sent();
      assertThat(requests).hasSize(expectedRequests);
      assertHeader(requests.get(0), initialBudget);
      long itemSize = workItem1.getSerializedSize();
      // First extension refills back up to initialBudget from the 3 received items.
      assertThat(requests.get(1).getRequestExtension())
          .isEqualTo(extension(GetWorkBudget.builder().setItems(3).setBytes(3 * itemSize).build()));
      // Second extension is the delta between finalBudget and initialBudget.
      assertThat(requests.get(2).getRequestExtension())
          .isEqualTo(extension(finalBudget.subtract(initialBudget)));
    } finally {
      shutdownStreamAndExecutor(executor);
    }
  }

  @Test
  public void testConsumedWorkItems_batchedChunkRefillsOnceBelowHalfThreshold()
      throws InterruptedException {
    DeferrableScheduledExecutorService executor = new DeferrableScheduledExecutorService();
    try {
      int expectedRequests = 3;
      CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
      TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
      GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
      GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(4).setBytes(1000).build();
      Set<Windmill.WorkItem> scheduledWorkItems = Collections.synchronizedSet(new HashSet<>());
      serviceRegistry.addService(testStub);
      stream =
          createDirectGetWorkStream(
              initialBudget,
              (work,
                  serializedWorkItemSize,
                  watermarks,
                  processingContext,
                  drainMode,
                  appliedFinalizeIds,
                  getWorkStreamLatencies) -> scheduledWorkItems.add(work),
              executor,
              Duration.ZERO);
      stream.start();

      Windmill.WorkItem workItem1 = createWorkItem("key1", 1L);
      Windmill.WorkItem workItem2 = createWorkItem("key2", 2L);
      Windmill.WorkItem workItem3 = createWorkItem("key3", 3L);
      Windmill.WorkItem workItem4 = createWorkItem("key4", 4L);
      Windmill.WorkItem workItem5 = createWorkItem("key5", 5L);
      Windmill.WorkItem workItem6 = createWorkItem("key6", 6L);
      Windmill.WorkItem workItem7 = createWorkItem("key7", 7L);

      // 2 of 4 items leaves exactly 50% (inFlight == request == 2); must NOT send an extension yet.
      testStub.injectResponse(createResponse(workItem1, workItem2));
      assertThat(requestObserver.sent()).hasSize(1);

      // 1 more item brings inFlight to 1 (< 50% of 4); must send a +3 extension.
      testStub.injectResponse(createResponse(workItem3));

      // A full 4-item batched chunk must send a single +4 extension (not split mid-chunk).
      testStub.injectResponse(createResponse(workItem4, workItem5, workItem6, workItem7));

      assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));
      assertThat(scheduledWorkItems)
          .containsExactly(
              workItem1, workItem2, workItem3, workItem4, workItem5, workItem6, workItem7);

      List<Windmill.StreamingGetWorkRequest> requests = requestObserver.sent();
      assertThat(requests).hasSize(expectedRequests);
      assertHeader(requests.get(0), initialBudget);
      long itemSize = workItem1.getSerializedSize();
      assertThat(requests.get(1).getRequestExtension())
          .isEqualTo(extension(GetWorkBudget.builder().setItems(3).setBytes(3 * itemSize).build()));
      assertThat(requests.get(2).getRequestExtension())
          .isEqualTo(extension(GetWorkBudget.builder().setItems(4).setBytes(4 * itemSize).build()));
    } finally {
      shutdownStreamAndExecutor(executor);
    }
  }

  @Test
  public void testConsumedWorkItems_longMaxValueByteBudget_keepsInFlightBytesExact()
      throws InterruptedException {
    DeferrableScheduledExecutorService executor = new DeferrableScheduledExecutorService();
    try {
      TestGetWorkRequestObserver requestObserver =
          new TestGetWorkRequestObserver(new CountDownLatch(3));
      GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
      serviceRegistry.addService(testStub);
      // A 1-item budget refills after every item, and the first refill pushes the requested byte
      // total past Long.MAX_VALUE.
      GetWorkBudget initialBudget =
          GetWorkBudget.builder().setItems(1).setBytes(Long.MAX_VALUE).build();
      stream =
          createDirectGetWorkStream(
              initialBudget, NO_OP_WORK_ITEM_SCHEDULER, executor, Duration.ZERO);
      stream.start();

      Windmill.WorkItem workItem1 = createWorkItem("key1", 1L);
      Windmill.WorkItem workItem2 = createWorkItem("much_longer_key2", 2L);
      assertThat(workItem2.getSerializedSize()).isGreaterThan(workItem1.getSerializedSize());

      // Defer async sends and run them after each response so extensions are sent in order.
      executor.deferring = true;
      testStub.injectResponse(createResponse(workItem1));
      executor.drainDeferred();
      testStub.injectResponse(createResponse(workItem2));
      executor.drainDeferred();

      List<Windmill.StreamingGetWorkRequest> requests = requestObserver.sent();
      assertThat(requests).hasSize(3);
      assertHeader(requests.get(0), initialBudget);
      assertThat(requests.get(1).getRequestExtension())
          .isEqualTo(
              extension(
                  GetWorkBudget.builder()
                      .setItems(1)
                      .setBytes(workItem1.getSerializedSize())
                      .build()));
      // Only the second item's bytes are requested again, not the bytes of both items.
      assertThat(requests.get(2).getRequestExtension())
          .isEqualTo(
              extension(
                  GetWorkBudget.builder()
                      .setItems(1)
                      .setBytes(workItem2.getSerializedSize())
                      .build()));
    } finally {
      shutdownStreamAndExecutor(executor);
    }
  }

  @Test
  public void testHalfClosePhysicalStream_staleExtensionAndClosingResponse_isolatedFromNewStream()
      throws InterruptedException {
    DeferrableScheduledExecutorService executor = new DeferrableScheduledExecutorService();
    try {
      MultiStreamTestStub stub = new MultiStreamTestStub();
      serviceRegistry.addService(stub);
      GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(1).setBytes(100).build();
      Set<Windmill.WorkItem> scheduledWorkItems = Collections.synchronizedSet(new HashSet<>());
      stream =
          createDirectGetWorkStream(
              initialBudget,
              (work,
                  serializedWorkItemSize,
                  watermarks,
                  processingContext,
                  drainMode,
                  appliedFinalizeIds,
                  getWorkStreamLatencies) -> scheduledWorkItems.add(work),
              executor,
              Duration.ofSeconds(60));
      stream.start();
      MultiStreamTestStub.TestStream stream0 = stub.takeStream();
      assertHeader(stream0.takeRequest(), initialBudget);

      // Deliver only the first chunk of workItem1 on stream 0 before half-close.
      Windmill.WorkItem workItem1 = createWorkItem("split_across_half_close", 1L);
      Windmill.WorkItem workItem2 = createWorkItem("after_half_close", 2L);
      ByteString item1Bytes = workItem1.toByteString();
      int splitIdx = item1Bytes.size() / 2;
      stream0.injectResponse(
          createResponse(
              Collections.singletonList(item1Bytes.substring(0, splitIdx)),
              item1Bytes.size() - splitIdx));

      // Queue a stream 0 extension task without executing it yet, then half-close stream 0 into
      // stream 1.
      GetWorkBudget intermediateBudget = GetWorkBudget.builder().setItems(4).setBytes(1000).build();
      executor.deferring = true;
      stream.setBudget(intermediateBudget);
      executor.deferring = false;

      assertTrue(executor.unblockNextFuture());
      MultiStreamTestStub.TestStream stream1 = stub.takeStream();
      assertHeader(stream1.takeRequest(), intermediateBudget);

      // Complete workItem1 and send workItem2 on closing stream 0; scheduler must deliver both
      // items while stream 1 ignores their budget consumption.
      stream0.injectResponse(
          createResponse(
              Arrays.asList(item1Bytes.substring(splitIdx), workItem2.toByteString()), 0));
      assertThat(scheduledWorkItems).containsExactly(workItem1, workItem2);

      // Drain the stale stream 0 extension task; currentPhysicalStream gating must drop it.
      executor.drainDeferred();

      GetWorkBudget finalBudget = GetWorkBudget.builder().setItems(20).setBytes(5000).build();
      stream.setBudget(finalBudget);
      Windmill.StreamingGetWorkRequest stream1Ext = stream1.takeRequest();
      assertTrue(stream1Ext.hasRequestExtension());
      assertThat(stream1Ext.getRequestExtension())
          .isEqualTo(extension(finalBudget.subtract(intermediateBudget)));
      assertThat(stream0.requests).isEmpty();
      assertThat(stream1.requests).isEmpty();
      assertThat(stub.streams).isEmpty();
    } finally {
      shutdownStreamAndExecutor(executor);
    }
  }

  @Test
  public void testOnDone_clearsActiveStreamOnlyForActiveStream() throws InterruptedException {
    DeferrableScheduledExecutorService executor = new DeferrableScheduledExecutorService();
    CountDownLatch inErrorBackoff = new CountDownLatch(1);
    CountDownLatch allowRestart = new CountDownLatch(1);
    try {
      MultiStreamTestStub stub = new MultiStreamTestStub();
      serviceRegistry.addService(stub);
      GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(1).setBytes(100).build();
      BackOff blockingBackOff =
          new BackOff() {
            @Override
            public void reset() {}

            @Override
            public long nextBackOffMillis() {
              inErrorBackoff.countDown();
              try {
                assertTrue(allowRestart.await(5, TimeUnit.SECONDS));
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              return 0L;
            }
          };
      stream =
          GrpcDirectGetWorkStream.create(
              "",
              responseObserver ->
                  CloudWindmillServiceV1Alpha1Grpc.newStub(inProcessChannel)
                      .getWorkStream(responseObserver),
              Windmill.GetWorkRequest.newBuilder()
                  .setClientId(TEST_JOB_HEADER.getClientId())
                  .setJobId(TEST_JOB_HEADER.getJobId())
                  .setProjectId(TEST_JOB_HEADER.getProjectId())
                  .setWorkerId(TEST_JOB_HEADER.getWorkerId())
                  .setMaxItems(initialBudget.items())
                  .setMaxBytes(initialBudget.bytes())
                  .build(),
              blockingBackOff,
              StreamObserverFactory.direct(300, 1),
              Collections.newSetFromMap(new ConcurrentHashMap<>()),
              1,
              false,
              /* autoExtendOnReceive= */ true,
              mock(HeartbeatSender.class),
              mock(GetDataClient.class),
              mock(WorkCommitter.class),
              NO_OP_WORK_ITEM_SCHEDULER,
              Duration.ofSeconds(60),
              executor);
      stream.start();
      MultiStreamTestStub.TestStream stream0 = stub.takeStream();
      assertHeader(stream0.takeRequest(), initialBudget);

      // Half-close stream 0 into replacement stream 1, then complete stream 0. Its onDone must not
      // clear stream 1 as the active stream.
      assertTrue(executor.unblockNextFuture());
      MultiStreamTestStub.TestStream stream1 = stub.takeStream();
      assertHeader(stream1.takeRequest(), initialBudget);

      stream0.responseObserver.onCompleted();
      CountDownLatch stream0Done = new CountDownLatch(1);
      executor.execute(stream0Done::countDown);
      assertTrue(stream0Done.await(5, TimeUnit.SECONDS));

      GetWorkBudget intermediateBudget = GetWorkBudget.builder().setItems(4).setBytes(1000).build();
      stream.setBudget(intermediateBudget);
      Windmill.StreamingGetWorkRequest stream1Ext = stream1.takeRequest();
      assertTrue(stream1Ext.hasRequestExtension());
      assertThat(stream1Ext.getRequestExtension())
          .isEqualTo(extension(intermediateBudget.subtract(initialBudget)));

      // Failing the active stream clears activeStream in onDone, so a setBudget() during error
      // backoff defers to the next stream's header without queuing an extension task.
      stream1.responseObserver.onError(Status.UNAVAILABLE.asRuntimeException());
      assertTrue(inErrorBackoff.await(5, TimeUnit.SECONDS));

      GetWorkBudget finalBudget = GetWorkBudget.builder().setItems(20).setBytes(5000).build();
      executor.deferring = true;
      stream.setBudget(finalBudget);
      assertThat(executor.deferred).isEmpty();
      executor.deferring = false;

      allowRestart.countDown();
      MultiStreamTestStub.TestStream stream2 = stub.takeStream();
      assertHeader(stream2.takeRequest(), finalBudget);
      assertThat(stream0.requests).isEmpty();
      assertThat(stream1.requests).isEmpty();
      assertThat(stream2.requests).isEmpty();
      assertThat(stub.streams).isEmpty();
    } finally {
      allowRestart.countDown();
      shutdownStreamAndExecutor(executor);
    }
  }

  private void shutdownStreamAndExecutor(DeferrableScheduledExecutorService executor)
      throws InterruptedException {
    executor.deferring = false;
    if (stream != null) {
      stream.shutdown();
    }
    inProcessChannel.shutdownNow();
    if (stream != null) {
      assertTrue(stream.awaitTermination(5, TimeUnit.SECONDS));
    }
    executor.shutdownNow();
  }

  private static Windmill.WorkItem createWorkItem(String key, long token) {
    return Windmill.WorkItem.newBuilder()
        .setKey(ByteString.copyFromUtf8(key))
        .setWorkToken(token)
        .setShardingKey(token)
        .setCacheToken(token)
        .build();
  }

  private GrpcDirectGetWorkStream createDirectGetWorkStream(
      GetWorkBudget initialBudget,
      WorkItemScheduler workItemScheduler,
      ScheduledExecutorService executor,
      Duration halfClosePhysicalStreamAfter) {
    return (GrpcDirectGetWorkStream)
        GrpcWindmillStreamFactory.of(TEST_JOB_HEADER)
            .setScheduledExecutorServiceSupplier(() -> executor)
            .setDirectStreamingRpcPhysicalStreamHalfCloseAfter(halfClosePhysicalStreamAfter)
            .build()
            .createDirectGetWorkStream(
                WindmillConnection.builder()
                    .setStubSupplier(
                        () -> CloudWindmillServiceV1Alpha1Grpc.newStub(inProcessChannel))
                    .build(),
                Windmill.GetWorkRequest.newBuilder()
                    .setClientId(TEST_JOB_HEADER.getClientId())
                    .setJobId(TEST_JOB_HEADER.getJobId())
                    .setProjectId(TEST_JOB_HEADER.getProjectId())
                    .setWorkerId(TEST_JOB_HEADER.getWorkerId())
                    .setMaxItems(initialBudget.items())
                    .setMaxBytes(initialBudget.bytes())
                    .build(),
                mock(HeartbeatSender.class),
                mock(GetDataClient.class),
                mock(WorkCommitter.class),
                workItemScheduler);
  }

  /** Buffers {@code execute()} tasks on demand so tests can control when async sends run. */
  private static final class DeferrableScheduledExecutorService
      extends TriggeredScheduledExecutorService {
    private final List<Runnable> deferred = Collections.synchronizedList(new ArrayList<>());
    private volatile boolean deferring;

    @Override
    public void execute(Runnable command) {
      if (deferring) {
        deferred.add(command);
      } else {
        super.execute(command);
      }
    }

    private void drainDeferred() throws InterruptedException {
      List<Runnable> tasks;
      synchronized (deferred) {
        tasks = new ArrayList<>(deferred);
        deferred.clear();
      }
      if (!tasks.isEmpty()) {
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        super.execute(
            () -> {
              try {
                tasks.forEach(Runnable::run);
              } catch (Throwable t) {
                failure.set(t);
              } finally {
                done.countDown();
              }
            });
        assertTrue(done.await(5, TimeUnit.SECONDS));
        Throwable thrown = failure.get();
        if (thrown != null) {
          throw new AssertionError("Deferred task failed", thrown);
        }
      }
    }
  }

  private static class MultiStreamTestStub
      extends CloudWindmillServiceV1Alpha1Grpc.CloudWindmillServiceV1Alpha1ImplBase {
    private static final class TestStream {
      private final BlockingQueue<Windmill.StreamingGetWorkRequest> requests =
          new LinkedBlockingQueue<>();
      private final StreamObserver<Windmill.StreamingGetWorkResponseChunk> responseObserver;

      private TestStream(StreamObserver<Windmill.StreamingGetWorkResponseChunk> responseObserver) {
        this.responseObserver = responseObserver;
      }

      private Windmill.StreamingGetWorkRequest takeRequest() throws InterruptedException {
        return checkNotNull(requests.poll(5, TimeUnit.SECONDS), "Timed out waiting for request");
      }

      private void injectResponse(Windmill.StreamingGetWorkResponseChunk chunk) {
        responseObserver.onNext(chunk);
      }
    }

    private final BlockingQueue<TestStream> streams = new LinkedBlockingQueue<>();

    @Override
    public StreamObserver<Windmill.StreamingGetWorkRequest> getWorkStream(
        StreamObserver<Windmill.StreamingGetWorkResponseChunk> responseObserver) {
      TestStream testStream = new TestStream(responseObserver);
      streams.add(testStream);
      return new StreamObserver<Windmill.StreamingGetWorkRequest>() {
        @Override
        public void onNext(Windmill.StreamingGetWorkRequest request) {
          testStream.requests.add(request);
        }

        @Override
        public void onError(Throwable throwable) {}

        @Override
        public void onCompleted() {}
      };
    }

    private TestStream takeStream() throws InterruptedException {
      return checkNotNull(streams.poll(5, TimeUnit.SECONDS), "Timed out waiting for stream");
    }
  }

  @Test
  public void testSetBudget_oversizedWorkItem_preservesNegativeByteDebtUntilRefilled()
      throws InterruptedException {
    DeferrableScheduledExecutorService executor = new DeferrableScheduledExecutorService();
    try {
      int expectedRequests = 2;
      CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
      TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
      GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
      serviceRegistry.addService(testStub);
      GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(10).setBytes(20).build();
      CountDownLatch workScheduled = new CountDownLatch(1);
      stream =
          createDirectGetWorkStream(
              initialBudget,
              (work,
                  serializedWorkItemSize,
                  watermarks,
                  processingContext,
                  drainMode,
                  appliedFinalizeIds,
                  getWorkStreamLatencies) -> {
                // Clamp budget to zero while worker is busy; no extension should be sent yet and
                // the negative byte overdraft must not be repaid.
                stream.setBudget(GetWorkBudget.noBudget());
                workScheduled.countDown();
              },
              executor,
              Duration.ZERO);
      stream.start();

      Windmill.WorkItem oversizedWorkItem =
          Windmill.WorkItem.newBuilder()
              .setKey(
                  ByteString.copyFromUtf8(
                      "oversized_work_item_key_exceeding_twenty_bytes_initial_budget"))
              .setWorkToken(1L)
              .setShardingKey(1L)
              .setCacheToken(1L)
              .build();
      assertThat(oversizedWorkItem.getSerializedSize()).isGreaterThan(20);

      // Defer async sends and run them before checking what was sent.
      executor.deferring = true;
      testStub.injectResponse(createResponse(oversizedWorkItem));
      assertTrue(workScheduled.await(5, TimeUnit.SECONDS));
      executor.drainDeferred();
      assertThat(requestObserver.sent()).hasSize(1);

      // When refilled back to initialBudget, extension must include the negative byte overdraft
      // so Windmill server's signed balance returns to initialBudget.bytes().
      stream.setBudget(initialBudget);
      executor.drainDeferred();
      assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));

      assertThat(requestObserver.sent()).hasSize(expectedRequests);
      assertHeader(requestObserver.sent().get(0), initialBudget);
      assertThat(Iterables.getLast(requestObserver.sent()).getRequestExtension())
          .isEqualTo(
              extension(
                  GetWorkBudget.builder()
                      .setItems(1)
                      .setBytes(oversizedWorkItem.getSerializedSize())
                      .build()));
    } finally {
      shutdownStreamAndExecutor(executor);
    }
  }

  @Test
  public void testAutoExtendOnReceiveDisabled_defersExtensionUntilSetBudget()
      throws InterruptedException {
    DeferrableScheduledExecutorService executor = new DeferrableScheduledExecutorService();
    try {
      int expectedRequests = 2;
      CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
      TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
      GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
      serviceRegistry.addService(testStub);

      GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(2).setBytes(20).build();
      CountDownLatch workScheduled = new CountDownLatch(2);
      stream =
          (GrpcDirectGetWorkStream)
              GrpcWindmillStreamFactory.of(TEST_JOB_HEADER)
                  .setAutoExtendDirectGetWorkBudgetOnReceive(false)
                  .setScheduledExecutorServiceSupplier(() -> executor)
                  .build()
                  .createDirectGetWorkStream(
                      WindmillConnection.from(
                          Endpoint.builder().setWorkerToken("backend_worker_token").build(),
                          ignored -> CloudWindmillServiceV1Alpha1Grpc.newStub(inProcessChannel)),
                      Windmill.GetWorkRequest.newBuilder()
                          .setClientId(TEST_JOB_HEADER.getClientId())
                          .setJobId(TEST_JOB_HEADER.getJobId())
                          .setProjectId(TEST_JOB_HEADER.getProjectId())
                          .setWorkerId(TEST_JOB_HEADER.getWorkerId())
                          .setMaxItems(initialBudget.items())
                          .setMaxBytes(initialBudget.bytes())
                          .build(),
                      mock(HeartbeatSender.class),
                      mock(GetDataClient.class),
                      mock(WorkCommitter.class),
                      (work,
                          serializedWorkItemSize,
                          watermarks,
                          processingContext,
                          drainMode,
                          appliedFinalizeIds,
                          getWorkStreamLatencies) -> workScheduled.countDown());
      stream.start();

      Windmill.WorkItem item1 =
          Windmill.WorkItem.newBuilder()
              .setKey(ByteString.copyFromUtf8("oversized_key_one_exceeding_budget"))
              .setWorkToken(1L)
              .setShardingKey(1L)
              .setCacheToken(1L)
              .build();
      Windmill.WorkItem item2 =
          Windmill.WorkItem.newBuilder()
              .setKey(ByteString.copyFromUtf8("k2"))
              .setWorkToken(2L)
              .setShardingKey(2L)
              .setCacheToken(2L)
              .build();

      // Drain 100% of item and byte budget without clamping max; no extension may be sent on
      // receive. Defer async sends and run them before checking that none was sent.
      executor.deferring = true;
      testStub.injectResponse(createResponse(item1, item2));
      assertTrue(workScheduled.await(5, TimeUnit.SECONDS));
      executor.drainDeferred();
      assertThat(requestObserver.sent()).hasSize(1);

      // Explicit setBudget() refills and repays the negative byte overdraft.
      stream.setBudget(initialBudget);
      executor.drainDeferred();
      assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));
      assertThat(requestObserver.sent()).hasSize(expectedRequests);
      assertHeader(requestObserver.sent().get(0), initialBudget);
      assertThat(Iterables.getLast(requestObserver.sent()).getRequestExtension())
          .isEqualTo(
              extension(
                  GetWorkBudget.builder()
                      .setItems(2)
                      .setBytes((long) item1.getSerializedSize() + item2.getSerializedSize())
                      .build()));
    } finally {
      shutdownStreamAndExecutor(executor);
    }
  }

  @Test
  public void testAutoExtendOnReceiveDisabled_dispatcherFallbackStillAutoExtendsOnReceive()
      throws InterruptedException {
    DeferrableScheduledExecutorService executor = new DeferrableScheduledExecutorService();
    try {
      int expectedRequests = 2;
      CountDownLatch waitForRequests = new CountDownLatch(expectedRequests);
      TestGetWorkRequestObserver requestObserver = new TestGetWorkRequestObserver(waitForRequests);
      GetWorkStreamTestStub testStub = new GetWorkStreamTestStub(requestObserver);
      serviceRegistry.addService(testStub);

      GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(1).setBytes(100).build();
      CountDownLatch workScheduled = new CountDownLatch(1);
      // Empty backend worker token represents a dispatcher CLOUDPATH fallback stream, which must
      // keep legacy auto-extend-on-receive even when direct-stream auto-extend is disabled.
      stream =
          (GrpcDirectGetWorkStream)
              GrpcWindmillStreamFactory.of(TEST_JOB_HEADER)
                  .setAutoExtendDirectGetWorkBudgetOnReceive(false)
                  .setScheduledExecutorServiceSupplier(() -> executor)
                  .build()
                  .createDirectGetWorkStream(
                      WindmillConnection.builder()
                          .setStubSupplier(
                              () -> CloudWindmillServiceV1Alpha1Grpc.newStub(inProcessChannel))
                          .build(),
                      Windmill.GetWorkRequest.newBuilder()
                          .setClientId(TEST_JOB_HEADER.getClientId())
                          .setJobId(TEST_JOB_HEADER.getJobId())
                          .setProjectId(TEST_JOB_HEADER.getProjectId())
                          .setWorkerId(TEST_JOB_HEADER.getWorkerId())
                          .setMaxItems(initialBudget.items())
                          .setMaxBytes(initialBudget.bytes())
                          .build(),
                      mock(HeartbeatSender.class),
                      mock(GetDataClient.class),
                      mock(WorkCommitter.class),
                      (work,
                          serializedWorkItemSize,
                          watermarks,
                          processingContext,
                          drainMode,
                          appliedFinalizeIds,
                          getWorkStreamLatencies) -> workScheduled.countDown());
      stream.start();

      Windmill.WorkItem item = createWorkItem("k1", 1L);
      executor.deferring = true;
      testStub.injectResponse(createResponse(item));
      assertTrue(workScheduled.await(5, TimeUnit.SECONDS));
      executor.drainDeferred();

      assertTrue(waitForRequests.await(5, TimeUnit.SECONDS));
      assertThat(requestObserver.sent()).hasSize(expectedRequests);
      assertHeader(requestObserver.sent().get(0), initialBudget);
      assertThat(Iterables.getLast(requestObserver.sent()).getRequestExtension())
          .isEqualTo(
              extension(
                  GetWorkBudget.builder().setItems(1).setBytes(item.getSerializedSize()).build()));
    } finally {
      shutdownStreamAndExecutor(executor);
    }
  }

  private static class GetWorkStreamTestStub
      extends CloudWindmillServiceV1Alpha1Grpc.CloudWindmillServiceV1Alpha1ImplBase {

    private final TestGetWorkRequestObserver requestObserver;
    private @Nullable StreamObserver<Windmill.StreamingGetWorkResponseChunk> responseObserver;
    private final CountDownLatch waitForStream = new CountDownLatch(1);

    private GetWorkStreamTestStub(TestGetWorkRequestObserver requestObserver) {
      this.requestObserver = requestObserver;
    }

    @Override
    public StreamObserver<Windmill.StreamingGetWorkRequest> getWorkStream(
        StreamObserver<Windmill.StreamingGetWorkResponseChunk> responseObserver) {
      assertThat(this.responseObserver).isNull();
      this.responseObserver = responseObserver;
      requestObserver.responseObserver = this.responseObserver;
      waitForStream.countDown();

      return requestObserver;
    }

    private void injectResponse(Windmill.StreamingGetWorkResponseChunk responseChunk)
        throws InterruptedException {
      waitForStream.await();
      checkNotNull(responseObserver).onNext(responseChunk);
    }
  }

  private static class TestGetWorkRequestObserver
      implements StreamObserver<Windmill.StreamingGetWorkRequest> {

    private final List<Windmill.StreamingGetWorkRequest> requests =
        Collections.synchronizedList(new ArrayList<>());
    private final CountDownLatch waitForRequests;
    private @Nullable volatile StreamObserver<Windmill.StreamingGetWorkResponseChunk>
        responseObserver;

    public TestGetWorkRequestObserver(CountDownLatch waitForRequests) {
      this.waitForRequests = waitForRequests;
    }

    @Override
    public void onNext(Windmill.StreamingGetWorkRequest request) {
      requests.add(request);
      waitForRequests.countDown();
    }

    @Override
    public void onError(Throwable throwable) {}

    @Override
    public void onCompleted() {
      responseObserver.onCompleted();
    }

    List<Windmill.StreamingGetWorkRequest> sent() {
      return requests;
    }
  }
}
