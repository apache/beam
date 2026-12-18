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
package org.apache.beam.runners.dataflow.worker.streaming.harness;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableCollection;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.net.HostAndPort;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.beam.runners.dataflow.worker.util.MemoryMonitor;
import org.apache.beam.runners.dataflow.worker.windmill.CloudWindmillMetadataServiceV1Alpha1Grpc;
import org.apache.beam.runners.dataflow.worker.windmill.CloudWindmillServiceV1Alpha1Grpc;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.GetWorkRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.JobHeader;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WorkerMetadataRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.WorkerMetadataResponse;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillServiceAddress;
import org.apache.beam.runners.dataflow.worker.windmill.client.commits.WorkCommitter;
import org.apache.beam.runners.dataflow.worker.windmill.client.getdata.ThrottlingGetDataMetricTracker;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.GrpcDispatcherClient;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.GrpcWindmillStreamFactory;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.stubs.ChannelCachingStubFactory;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.stubs.WindmillChannels;
import org.apache.beam.runners.dataflow.worker.windmill.testing.FakeWindmillStubFactory;
import org.apache.beam.runners.dataflow.worker.windmill.testing.FakeWindmillStubFactoryFactory;
import org.apache.beam.runners.dataflow.worker.windmill.work.WorkItemScheduler;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudget;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudgetDistributor;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudgetSpender;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Server;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.inprocess.InProcessServerBuilder;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.inprocess.InProcessSocketAddress;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.StreamObserver;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.testing.GrpcCleanupRule;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class FanOutStreamingEngineWorkerHarnessTest {
  private static final String CHANNEL_NAME = "FanOutStreamingEngineWorkerHarnessTest";
  private static final long WAIT_FOR_METADATA_INJECTIONS_SECONDS = 5;
  private static final long SERVER_SHUTDOWN_TIMEOUT_SECONDS = 30;
  private static final WindmillServiceAddress DEFAULT_WINDMILL_SERVICE_ADDRESS =
      WindmillServiceAddress.create(HostAndPort.fromParts(WindmillChannels.LOCALHOST, 443));
  private static final ImmutableMap<String, WorkerMetadataResponse.Endpoint> DEFAULT =
      ImmutableMap.of(
          "global_data",
          WorkerMetadataResponse.Endpoint.newBuilder()
              .setDirectEndpoint(DEFAULT_WINDMILL_SERVICE_ADDRESS.gcpServiceAddress().toString())
              .build());

  private static final String JOB_ID = "jobId";
  private static final String PROJECT_ID = "projectId";
  private static final String WORKER_ID = "workerId";
  private static final JobHeader JOB_HEADER =
      JobHeader.newBuilder()
          .setJobId(JOB_ID)
          .setProjectId(PROJECT_ID)
          .setWorkerId(WORKER_ID)
          .setClientId(1L)
          .build();

  @Rule
  public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule().setTimeout(3, TimeUnit.MINUTES);

  private final GrpcWindmillStreamFactory streamFactory =
      spy(GrpcWindmillStreamFactory.of(JOB_HEADER).build());
  private final ChannelCachingStubFactory stubFactory =
      new FakeWindmillStubFactory(
          () -> grpcCleanup.register(WindmillChannels.inProcessChannel(CHANNEL_NAME)));
  private final GrpcDispatcherClient dispatcherClient =
      GrpcDispatcherClient.forTesting(
          new FakeWindmillStubFactoryFactory(stubFactory),
          new ArrayList<>(),
          new ArrayList<>(),
          new HashSet<>());
  @Rule public transient Timeout globalTimeout = Timeout.seconds(600);
  private Server fakeStreamingEngineServer;
  private CountDownLatch getWorkerMetadataReady;
  private GetWorkerMetadataTestStub fakeGetWorkerMetadataStub;
  private FanOutStreamingEngineWorkerHarness fanOutStreamingEngineWorkProvider;

  private static WorkItemScheduler noOpProcessWorkItemFn() {
    return (workItem,
        serializedWorkItemSize,
        watermarks,
        processingContext,
        drainMode,
        appliedFinalizeIds,
        getWorkStreamLatencies) -> {};
  }

  private static GetWorkRequest getWorkRequest(long items, long bytes, String backendWorkerToken) {
    return GetWorkRequest.newBuilder()
        .setJobId(JOB_ID)
        .setProjectId(PROJECT_ID)
        .setWorkerId(WORKER_ID)
        .setClientId(JOB_HEADER.getClientId())
        .setMaxItems(items)
        .setMaxBytes(bytes)
        .setBackendWorkerToken(backendWorkerToken)
        .build();
  }

  private static WorkerMetadataResponse.Endpoint metadataResponseEndpoint(String workerToken) {
    return WorkerMetadataResponse.Endpoint.newBuilder()
        .setDirectEndpoint(DEFAULT_WINDMILL_SERVICE_ADDRESS.gcpServiceAddress().getHost())
        .setBackendWorkerToken(workerToken)
        .build();
  }

  @Before
  public void setUp() throws IOException {
    getWorkerMetadataReady = new CountDownLatch(1);
    fakeGetWorkerMetadataStub = new GetWorkerMetadataTestStub(getWorkerMetadataReady);
    fakeStreamingEngineServer =
        grpcCleanup
            .register(
                InProcessServerBuilder.forName(CHANNEL_NAME)
                    .directExecutor()
                    .addService(fakeGetWorkerMetadataStub)
                    .addService(new WindmillServiceFakeStub())
                    .build())
            .start();

    dispatcherClient.consumeWindmillDispatcherEndpoints(
        ImmutableSet.of(
            HostAndPort.fromString(new InProcessSocketAddress(CHANNEL_NAME).toString())));
  }

  @After
  public void cleanUp() throws InterruptedException {
    Preconditions.checkNotNull(fanOutStreamingEngineWorkProvider).shutdown();
    stubFactory.shutdown();
    fakeStreamingEngineServer.shutdown();
    if (!fakeStreamingEngineServer.awaitTermination(
        SERVER_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
      fakeStreamingEngineServer.shutdownNow();
    }
  }

  private FanOutStreamingEngineWorkerHarness newFanOutStreamingEngineWorkerHarness(
      GetWorkBudget getWorkBudget,
      GetWorkBudgetDistributor getWorkBudgetDistributor,
      WorkItemScheduler workItemScheduler)
      throws InterruptedException {
    return newFanOutStreamingEngineWorkerHarness(
        () -> getWorkBudget, getWorkBudgetDistributor, workItemScheduler);
  }

  private FanOutStreamingEngineWorkerHarness newFanOutStreamingEngineWorkerHarness(
      Supplier<GetWorkBudget> getWorkBudgetSupplier,
      GetWorkBudgetDistributor getWorkBudgetDistributor,
      WorkItemScheduler workItemScheduler)
      throws InterruptedException {
    FanOutStreamingEngineWorkerHarness harness =
        FanOutStreamingEngineWorkerHarness.forTesting(
            JOB_HEADER,
            getWorkBudgetSupplier,
            getWorkBudgetSupplier,
            ignored -> {},
            streamFactory,
            workItemScheduler,
            stubFactory,
            getWorkBudgetDistributor,
            dispatcherClient,
            ignored -> mock(WorkCommitter.class),
            new ThrottlingGetDataMetricTracker(mock(MemoryMonitor.class)));
    getWorkerMetadataReady.await();
    return harness;
  }

  @Test
  public void testStreamsStartCorrectly() throws InterruptedException {
    long items = 10L;
    long bytes = 10L;

    TestGetWorkBudgetDistributor getWorkBudgetDistributor = spy(new TestGetWorkBudgetDistributor());

    fanOutStreamingEngineWorkProvider =
        newFanOutStreamingEngineWorkerHarness(
            GetWorkBudget.builder().setItems(items).setBytes(bytes).build(),
            getWorkBudgetDistributor,
            noOpProcessWorkItemFn());

    String workerToken = "workerToken1";
    String workerToken2 = "workerToken2";

    fakeGetWorkerMetadataStub.injectWorkerMetadata(
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(1)
            .addWorkEndpoints(metadataResponseEndpoint(workerToken))
            .addWorkEndpoints(metadataResponseEndpoint(workerToken2))
            .putAllGlobalDataEndpoints(DEFAULT)
            .build());

    StreamingEngineBackends currentBackends = fanOutStreamingEngineWorkProvider.currentBackends();

    assertEquals(2, currentBackends.windmillStreams().size());
    Set<String> workerTokens =
        currentBackends.windmillStreams().keySet().stream()
            .map(endpoint -> endpoint.workerToken().orElseThrow(IllegalStateException::new))
            .collect(Collectors.toSet());

    assertTrue(workerTokens.contains(workerToken));
    assertTrue(workerTokens.contains(workerToken2));

    verify(getWorkBudgetDistributor, atLeast(1))
        .distributeBudget(
            any(), eq(GetWorkBudget.builder().setItems(items).setBytes(bytes).build()));

    verify(streamFactory, times(1))
        .createDirectGetWorkStream(
            any(),
            eq(getWorkRequest(0, 0, workerToken)),
            any(),
            any(),
            any(),
            eq(noOpProcessWorkItemFn()));
    verify(streamFactory, times(1))
        .createDirectGetWorkStream(
            any(),
            eq(getWorkRequest(0, 0, workerToken2)),
            any(),
            any(),
            any(),
            eq(noOpProcessWorkItemFn()));

    verify(streamFactory, times(3)).createDirectGetDataStream(any());
    verify(streamFactory, times(2)).createDirectCommitWorkStream(any());
  }

  @Test
  public void testOnNewWorkerMetadata_correctlyRemovesStaleWindmillServers()
      throws InterruptedException {
    GetWorkBudgetDistributor getWorkBudgetDistributor = mock(GetWorkBudgetDistributor.class);
    fanOutStreamingEngineWorkProvider =
        newFanOutStreamingEngineWorkerHarness(
            GetWorkBudget.builder().setItems(1).setBytes(1).build(),
            getWorkBudgetDistributor,
            noOpProcessWorkItemFn());

    String workerToken = "workerToken1";
    String workerToken2 = "workerToken2";
    String workerToken3 = "workerToken3";

    WorkerMetadataResponse firstWorkerMetadata =
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(1)
            .addWorkEndpoints(
                WorkerMetadataResponse.Endpoint.newBuilder()
                    .setBackendWorkerToken(workerToken)
                    .build())
            .addWorkEndpoints(
                WorkerMetadataResponse.Endpoint.newBuilder()
                    .setBackendWorkerToken(workerToken2)
                    .build())
            .putAllGlobalDataEndpoints(DEFAULT)
            .build();
    WorkerMetadataResponse secondWorkerMetadata =
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(2)
            .addWorkEndpoints(
                WorkerMetadataResponse.Endpoint.newBuilder()
                    .setBackendWorkerToken(workerToken3)
                    .build())
            .build();

    fakeGetWorkerMetadataStub.injectWorkerMetadata(firstWorkerMetadata);
    fakeGetWorkerMetadataStub.injectWorkerMetadata(secondWorkerMetadata);
    StreamingEngineBackends currentBackends = fanOutStreamingEngineWorkProvider.currentBackends();
    assertEquals(1, currentBackends.windmillStreams().size());
    Set<String> workerTokens =
        fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams().keySet().stream()
            .map(endpoint -> endpoint.workerToken().orElseThrow(IllegalStateException::new))
            .collect(Collectors.toSet());

    assertFalse(workerTokens.contains(workerToken));
    assertFalse(workerTokens.contains(workerToken2));
    assertTrue(currentBackends.globalDataStreams().isEmpty());
  }

  @Test
  public void testOnNewWorkerMetadata_redistributesBudget() throws InterruptedException {
    String workerToken = "workerToken1";
    String workerToken2 = "workerToken2";

    WorkerMetadataResponse firstWorkerMetadata =
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(1)
            .addWorkEndpoints(
                WorkerMetadataResponse.Endpoint.newBuilder()
                    .setBackendWorkerToken(workerToken)
                    .build())
            .putAllGlobalDataEndpoints(DEFAULT)
            .build();
    WorkerMetadataResponse secondWorkerMetadata =
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(2)
            .addWorkEndpoints(
                WorkerMetadataResponse.Endpoint.newBuilder()
                    .setBackendWorkerToken(workerToken2)
                    .build())
            .putAllGlobalDataEndpoints(DEFAULT)
            .build();

    TestGetWorkBudgetDistributor getWorkBudgetDistributor = spy(new TestGetWorkBudgetDistributor());
    fanOutStreamingEngineWorkProvider =
        newFanOutStreamingEngineWorkerHarness(
            GetWorkBudget.builder().setItems(1).setBytes(1).build(),
            getWorkBudgetDistributor,
            noOpProcessWorkItemFn());

    fakeGetWorkerMetadataStub.injectWorkerMetadata(firstWorkerMetadata);
    verify(getWorkBudgetDistributor, times(1)).distributeBudget(any(), any());
    TimeUnit.SECONDS.sleep(WAIT_FOR_METADATA_INJECTIONS_SECONDS);
    fakeGetWorkerMetadataStub.injectWorkerMetadata(secondWorkerMetadata);
    verify(getWorkBudgetDistributor, times(2)).distributeBudget(any(), any());
    TimeUnit.SECONDS.sleep(WAIT_FOR_METADATA_INJECTIONS_SECONDS);
  }

  @Test
  public void testOnNewWorkerMetadata_alternatesConnectivityTypesAndRemovesStaleEndpoints()
      throws InterruptedException {
    String workerToken = "workerToken1";

    WorkerMetadataResponse cloudPathMetadata =
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(1)
            .setEndpointType(Windmill.WorkerMetadataResponse.EndpointType.CLOUDPATH)
            .addWorkEndpoints(
                WorkerMetadataResponse.Endpoint.newBuilder()
                    .setBackendWorkerToken(workerToken)
                    .build())
            .putAllGlobalDataEndpoints(DEFAULT)
            .build();
    WorkerMetadataResponse directPathMetadata =
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(1)
            .setEndpointType(Windmill.WorkerMetadataResponse.EndpointType.DIRECTPATH)
            .addWorkEndpoints(
                WorkerMetadataResponse.Endpoint.newBuilder()
                    .setBackendWorkerToken(workerToken + "1")
                    .build())
            .addWorkEndpoints(
                WorkerMetadataResponse.Endpoint.newBuilder()
                    .setBackendWorkerToken(workerToken + "2")
                    .build())
            .putAllGlobalDataEndpoints(DEFAULT)
            .build();
    WorkerMetadataResponse directPathMetadata2 =
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(1)
            .setEndpointType(Windmill.WorkerMetadataResponse.EndpointType.DIRECTPATH)
            .addWorkEndpoints(
                WorkerMetadataResponse.Endpoint.newBuilder()
                    .setBackendWorkerToken(workerToken + "3")
                    .build())
            .putAllGlobalDataEndpoints(DEFAULT)
            .build();

    TestGetWorkBudgetDistributor getWorkBudgetDistributor = spy(new TestGetWorkBudgetDistributor());
    fanOutStreamingEngineWorkProvider =
        newFanOutStreamingEngineWorkerHarness(
            GetWorkBudget.builder().setItems(1).setBytes(1).build(),
            getWorkBudgetDistributor,
            noOpProcessWorkItemFn());

    // Sequence : CLOUDPATH -> DIRECTPATH -> CLOUDPATH -> DIRECTPATH
    // Start with CLOUDPATH (version 1, 1 endpoint)
    // Verifies: version > pendingMetadataVersion condition triggers consumption
    fakeGetWorkerMetadataStub.injectWorkerMetadata(cloudPathMetadata);
    verify(getWorkBudgetDistributor, times(1)).distributeBudget(any(), any());
    TimeUnit.SECONDS.sleep(WAIT_FOR_METADATA_INJECTIONS_SECONDS);
    assertThat(fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams()).hasSize(1);
    assertThat(
            fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams().keySet().stream()
                .map(endpoint -> endpoint.workerToken().orElse(""))
                .collect(Collectors.toSet()))
        .contains(workerToken);

    // Switch to DIRECTPATH (same version 1, 2 endpoints, different type)
    // Verifies: type change at same version triggers consumption (consumeWorkerMetadata lines
    // 284-286)
    fakeGetWorkerMetadataStub.injectWorkerMetadata(directPathMetadata);
    verify(getWorkBudgetDistributor, times(2)).distributeBudget(any(), any());
    TimeUnit.SECONDS.sleep(WAIT_FOR_METADATA_INJECTIONS_SECONDS);
    assertThat(fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams().values())
        .hasSize(2);
    // Verifies: stale CLOUDPATH endpoint is not consumed
    Set<String> directPathTokens =
        fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams().keySet().stream()
            .map(endpoint -> endpoint.workerToken().orElse(""))
            .collect(Collectors.toSet());
    assertThat(directPathTokens).contains(workerToken + "1");
    assertThat(directPathTokens).contains(workerToken + "2");
    assertThat(directPathTokens).containsNoneIn(java.util.Arrays.asList(workerToken));

    // Switch back to CLOUDPATH (same version 1, 1 endpoint, different type)
    fakeGetWorkerMetadataStub.injectWorkerMetadata(cloudPathMetadata);
    verify(getWorkBudgetDistributor, times(3)).distributeBudget(any(), any());
    TimeUnit.SECONDS.sleep(WAIT_FOR_METADATA_INJECTIONS_SECONDS);
    assertThat(fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams().values())
        .hasSize(1);
    // Verifies: stale DIRECTPATH endpoints are not consumed
    Set<String> cloudPathTokens =
        fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams().keySet().stream()
            .map(endpoint -> endpoint.workerToken().orElse(""))
            .collect(Collectors.toSet());
    assertThat(cloudPathTokens).contains(workerToken);
    assertThat(cloudPathTokens)
        .containsNoneIn(java.util.Arrays.asList(workerToken + "1", workerToken + "2"));

    // Switch to DIRECTPATH (same version 1, 2 endpoints, different type)
    // Verifies: type change works in both directions
    fakeGetWorkerMetadataStub.injectWorkerMetadata(directPathMetadata);
    verify(getWorkBudgetDistributor, times(4)).distributeBudget(any(), any());
    TimeUnit.SECONDS.sleep(WAIT_FOR_METADATA_INJECTIONS_SECONDS);
    assertThat(fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams()).hasSize(2);
    directPathTokens =
        fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams().keySet().stream()
            .map(endpoint -> endpoint.workerToken().orElse(""))
            .collect(Collectors.toSet());
    assertThat(directPathTokens).contains(workerToken + "1");
    assertThat(directPathTokens).contains(workerToken + "2");
    assertThat(directPathTokens).containsNoneIn(java.util.Arrays.asList(workerToken));

    // Switch to DIRECTPATH (same version 1, 1 endpoint, same type)
    // Verifies: same version same type does not trigger consumption, endpoints remain the same
    fakeGetWorkerMetadataStub.injectWorkerMetadata(directPathMetadata2);
    verify(getWorkBudgetDistributor, times(4)).distributeBudget(any(), any());
    TimeUnit.SECONDS.sleep(WAIT_FOR_METADATA_INJECTIONS_SECONDS);
    assertThat(fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams()).hasSize(2);
    directPathTokens =
        fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams().keySet().stream()
            .map(endpoint -> endpoint.workerToken().orElse(""))
            .collect(Collectors.toSet());
    assertThat(directPathTokens).contains(workerToken + "1");
    assertThat(directPathTokens).contains(workerToken + "2");
    assertThat(directPathTokens).containsNoneIn(java.util.Arrays.asList(workerToken + "3"));

    directPathMetadata2 = directPathMetadata2.toBuilder().setMetadataVersion(2).build();

    // Final switch back to DIRECTPATH (different version:2, 1 endpoint, same type)
    // Verifies: version change triggers consumption even if type is the same.
    fakeGetWorkerMetadataStub.injectWorkerMetadata(directPathMetadata2);
    verify(getWorkBudgetDistributor, times(5)).distributeBudget(any(), any());
    TimeUnit.SECONDS.sleep(WAIT_FOR_METADATA_INJECTIONS_SECONDS);
    assertThat(fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams()).hasSize(1);
    directPathTokens =
        fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams().keySet().stream()
            .map(endpoint -> endpoint.workerToken().orElse(""))
            .collect(Collectors.toSet());
    assertThat(directPathTokens)
        .containsNoneIn(java.util.Arrays.asList(workerToken + "1", workerToken + "2"));
    assertThat(directPathTokens).contains(workerToken + "3");
  }

  @Test
  public void testRefreshBudget_distributesBudgetToCurrentStreams() throws InterruptedException {
    GetWorkBudget totalBudget = GetWorkBudget.builder().setItems(20L).setBytes(2000L).build();
    ArrayList<Integer> observedStreamCounts = new ArrayList<>();
    ArrayList<GetWorkBudget> observedBudgets = new ArrayList<>();
    GetWorkBudgetDistributor capturingDistributor =
        new GetWorkBudgetDistributor() {
          @Override
          public <T extends GetWorkBudgetSpender> void distributeBudget(
              ImmutableCollection<T> streams, GetWorkBudget getWorkBudget) {
            observedStreamCounts.add(streams.size());
            observedBudgets.add(getWorkBudget);
            streams.forEach(stream -> stream.setBudget(getWorkBudget));
          }
        };

    fanOutStreamingEngineWorkProvider =
        newFanOutStreamingEngineWorkerHarness(
            totalBudget, capturingDistributor, noOpProcessWorkItemFn());

    // Calling refreshBudget before any endpoints arrive should safely pass 0 streams.
    fanOutStreamingEngineWorkProvider.refreshBudget();
    assertThat(observedStreamCounts).containsExactly(0);
    assertThat(observedBudgets).containsExactly(totalBudget);

    // Inject 2 endpoints -> triggers distribution #2 from consumeWindmillWorkerEndpoints.
    fakeGetWorkerMetadataStub.injectWorkerMetadata(
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(1)
            .addWorkEndpoints(metadataResponseEndpoint("workerToken1"))
            .addWorkEndpoints(metadataResponseEndpoint("workerToken2"))
            .putAllGlobalDataEndpoints(DEFAULT)
            .build());
    assertThat(observedStreamCounts).containsExactly(0, 2).inOrder();

    // Explicit refreshBudget() redistributes totalBudget across all active streams.
    fanOutStreamingEngineWorkProvider.refreshBudget();
    assertThat(observedStreamCounts).containsExactly(0, 2, 2).inOrder();
    assertThat(observedBudgets).containsExactly(totalBudget, totalBudget, totalBudget);
  }

  @Test
  public void testRefreshBudget_usesUpdatedBudgetFromSupplier() throws InterruptedException {
    GetWorkBudget initialBudget = GetWorkBudget.builder().setItems(10).setBytes(1000).build();
    GetWorkBudget resizedBudget = GetWorkBudget.builder().setItems(25).setBytes(2500).build();
    AtomicReference<GetWorkBudget> liveBudget = new AtomicReference<>(initialBudget);
    ArrayList<GetWorkBudget> observedBudgets = new ArrayList<>();
    GetWorkBudgetDistributor capturingDistributor =
        new GetWorkBudgetDistributor() {
          @Override
          public <T extends GetWorkBudgetSpender> void distributeBudget(
              ImmutableCollection<T> streams, GetWorkBudget getWorkBudget) {
            observedBudgets.add(getWorkBudget);
            streams.forEach(stream -> stream.setBudget(getWorkBudget));
          }
        };

    fanOutStreamingEngineWorkProvider =
        newFanOutStreamingEngineWorkerHarness(
            liveBudget::get, capturingDistributor, noOpProcessWorkItemFn());

    fakeGetWorkerMetadataStub.injectWorkerMetadata(
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(1)
            .addWorkEndpoints(metadataResponseEndpoint("workerToken1"))
            .putAllGlobalDataEndpoints(DEFAULT)
            .build());
    assertThat(observedBudgets).containsExactly(initialBudget);

    liveBudget.set(resizedBudget);
    fanOutStreamingEngineWorkProvider.refreshBudget();
    assertThat(observedBudgets).containsExactly(initialBudget, resizedBudget).inOrder();
  }

  @Test
  public void testRefreshBudget_doesNotDistributeStaleBackendsAfterEndpointUpdate()
      throws InterruptedException {
    AtomicReference<Thread> refreshThreadToBlock = new AtomicReference<>();
    CountDownLatch refreshDistributing = new CountDownLatch(1);
    CountDownLatch releaseRefresh = new CountDownLatch(1);
    List<ImmutableSet<GetWorkBudgetSpender>> distributions =
        Collections.synchronizedList(new ArrayList<>());
    GetWorkBudgetDistributor recordingDistributor =
        new GetWorkBudgetDistributor() {
          @Override
          public <T extends GetWorkBudgetSpender> void distributeBudget(
              ImmutableCollection<T> streams, GetWorkBudget getWorkBudget) {
            if (Thread.currentThread() == refreshThreadToBlock.get()) {
              // The refresh already read the current backends; hold it before it distributes.
              refreshDistributing.countDown();
              try {
                releaseRefresh.await(30, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            }
            distributions.add(ImmutableSet.<GetWorkBudgetSpender>copyOf(streams));
          }
        };

    fanOutStreamingEngineWorkProvider =
        newFanOutStreamingEngineWorkerHarness(
            GetWorkBudget.builder().setItems(10).setBytes(1000).build(),
            recordingDistributor,
            noOpProcessWorkItemFn());
    fakeGetWorkerMetadataStub.injectWorkerMetadata(
        WorkerMetadataResponse.newBuilder()
            .setMetadataVersion(1)
            .addWorkEndpoints(metadataResponseEndpoint("workerToken1"))
            .putAllGlobalDataEndpoints(DEFAULT)
            .build());

    Thread refreshThread = new Thread(fanOutStreamingEngineWorkProvider::refreshBudget);
    Thread metadataThread =
        new Thread(
            () ->
                fakeGetWorkerMetadataStub.injectWorkerMetadata(
                    WorkerMetadataResponse.newBuilder()
                        .setMetadataVersion(2)
                        .addWorkEndpoints(metadataResponseEndpoint("workerToken1"))
                        .addWorkEndpoints(metadataResponseEndpoint("workerToken2"))
                        .putAllGlobalDataEndpoints(DEFAULT)
                        .build()));
    try {
      // Block a refresh after it read the version 1 backends.
      refreshThreadToBlock.set(refreshThread);
      refreshThread.start();
      assertTrue(refreshDistributing.await(30, TimeUnit.SECONDS));

      // Deliver version 2 while the refresh is blocked. The update has to wait for the refresh to
      // finish distributing; without that ordering it distributes right away and returns.
      metadataThread.start();
      long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (metadataThread.isAlive() && !isBlockedOn(metadataThread, refreshThread)) {
        assertTrue(
            "Timed out waiting for the endpoint update", System.nanoTime() - deadlineNanos < 0);
        Thread.sleep(5);
      }
    } finally {
      releaseRefresh.countDown();
    }
    refreshThread.join(TimeUnit.SECONDS.toMillis(30));
    metadataThread.join(TimeUnit.SECONDS.toMillis(30));
    assertFalse(refreshThread.isAlive());
    assertFalse(metadataThread.isAlive());

    // The last distribution covers the version 2 backends, not the refresh's stale snapshot.
    ImmutableCollection<WindmillStreamSender> currentStreams =
        fanOutStreamingEngineWorkProvider.currentBackends().windmillStreams().values();
    assertThat(currentStreams).hasSize(2);
    assertThat(Iterables.getLast(distributions)).containsExactlyElementsIn(currentStreams);
  }

  /** Returns whether {@code waiter} is blocked entering a monitor that {@code owner} holds. */
  private static boolean isBlockedOn(Thread waiter, Thread owner) {
    ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(waiter.getId());
    return info != null
        && info.getThreadState() == Thread.State.BLOCKED
        && info.getLockOwnerId() == owner.getId();
  }

  private static class WindmillServiceFakeStub
      extends CloudWindmillServiceV1Alpha1Grpc.CloudWindmillServiceV1Alpha1ImplBase {
    @Override
    public StreamObserver<Windmill.StreamingGetDataRequest> getDataStream(
        StreamObserver<Windmill.StreamingGetDataResponse> responseObserver) {
      return new StreamObserver<Windmill.StreamingGetDataRequest>() {
        @Override
        public void onNext(Windmill.StreamingGetDataRequest getDataRequest) {}

        @Override
        public void onError(Throwable throwable) {
          responseObserver.onError(throwable);
        }

        @Override
        public void onCompleted() {
          responseObserver.onCompleted();
        }
      };
    }

    @Override
    public StreamObserver<Windmill.StreamingGetWorkRequest> getWorkStream(
        StreamObserver<Windmill.StreamingGetWorkResponseChunk> responseObserver) {
      return new StreamObserver<Windmill.StreamingGetWorkRequest>() {
        @Override
        public void onNext(Windmill.StreamingGetWorkRequest getWorkRequest) {}

        @Override
        public void onError(Throwable throwable) {
          responseObserver.onError(throwable);
        }

        @Override
        public void onCompleted() {
          responseObserver.onCompleted();
        }
      };
    }

    @Override
    public StreamObserver<Windmill.StreamingCommitWorkRequest> commitWorkStream(
        StreamObserver<Windmill.StreamingCommitResponse> responseObserver) {
      return new StreamObserver<Windmill.StreamingCommitWorkRequest>() {
        @Override
        public void onNext(Windmill.StreamingCommitWorkRequest streamingCommitWorkRequest) {}

        @Override
        public void onError(Throwable throwable) {
          responseObserver.onError(throwable);
        }

        @Override
        public void onCompleted() {
          responseObserver.onCompleted();
        }
      };
    }
  }

  private static class GetWorkerMetadataTestStub
      extends CloudWindmillMetadataServiceV1Alpha1Grpc
          .CloudWindmillMetadataServiceV1Alpha1ImplBase {
    private final CountDownLatch ready;
    private @Nullable StreamObserver<WorkerMetadataResponse> responseObserver;

    private GetWorkerMetadataTestStub(CountDownLatch ready) {
      this.ready = ready;
    }

    @Override
    public StreamObserver<WorkerMetadataRequest> getWorkerMetadata(
        StreamObserver<WorkerMetadataResponse> responseObserver) {
      if (this.responseObserver == null) {
        ready.countDown();
        this.responseObserver = responseObserver;
      }

      return new StreamObserver<WorkerMetadataRequest>() {
        @Override
        public void onNext(WorkerMetadataRequest workerMetadataRequest) {}

        @Override
        public void onError(Throwable throwable) {
          if (responseObserver != null) {
            responseObserver.onError(throwable);
          }
        }

        @Override
        public void onCompleted() {
          if (responseObserver != null) {
            responseObserver.onCompleted();
          }
        }
      };
    }

    private void injectWorkerMetadata(WorkerMetadataResponse response) {
      if (responseObserver != null) {
        responseObserver.onNext(response);
      }
    }
  }

  private static class TestGetWorkBudgetDistributor implements GetWorkBudgetDistributor {
    @Override
    public <T extends GetWorkBudgetSpender> void distributeBudget(
        ImmutableCollection<T> streams, GetWorkBudget getWorkBudget) {
      streams.forEach(stream -> stream.setBudget(getWorkBudget.items(), getWorkBudget.bytes()));
    }
  }
}
