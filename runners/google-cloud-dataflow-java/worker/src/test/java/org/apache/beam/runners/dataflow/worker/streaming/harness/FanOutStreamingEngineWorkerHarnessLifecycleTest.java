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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.net.HostAndPort;
import com.google.common.util.concurrent.Uninterruptibles;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.beam.runners.dataflow.worker.util.MemoryMonitor;
import org.apache.beam.runners.dataflow.worker.windmill.CloudWindmillServiceV1Alpha1Grpc;
import org.apache.beam.runners.dataflow.worker.windmill.CloudWindmillServiceV1Alpha1Grpc.CloudWindmillServiceV1Alpha1Stub;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.JobHeader;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillConnection;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillEndpoints;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillEndpoints.Endpoint;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillServiceAddress;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillServiceAddress.AuthenticatedGcpServiceAddress;
import org.apache.beam.runners.dataflow.worker.windmill.client.WindmillStream.CommitWorkStream;
import org.apache.beam.runners.dataflow.worker.windmill.client.WindmillStream.GetDataStream;
import org.apache.beam.runners.dataflow.worker.windmill.client.WindmillStream.GetWorkStream;
import org.apache.beam.runners.dataflow.worker.windmill.client.WindmillStream.GetWorkerMetadataStream;
import org.apache.beam.runners.dataflow.worker.windmill.client.commits.WorkCommitter;
import org.apache.beam.runners.dataflow.worker.windmill.client.getdata.ThrottlingGetDataMetricTracker;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.GrpcDispatcherClient;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.GrpcWindmillStreamFactory;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.stubs.ChannelCachingStubFactory;
import org.apache.beam.runners.dataflow.worker.windmill.work.WorkItemScheduler;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudget;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudgetDistributor;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Channel;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;

@RunWith(JUnit4.class)
public class FanOutStreamingEngineWorkerHarnessLifecycleTest {
  private static final JobHeader JOB_HEADER =
      JobHeader.newBuilder()
          .setJobId("jobId")
          .setProjectId("projectId")
          .setWorkerId("workerId")
          .setClientId(1L)
          .build();
  private static final WindmillServiceAddress DISPATCHER_ADDRESS =
      WindmillServiceAddress.create(
          HostAndPort.fromParts("us-central1-dataflowstreaming-pa.googleapis.com", 443));
  private static final WindmillServiceAddress DIRECT_IPV6_ADDRESS_1 =
      WindmillServiceAddress.create(
          AuthenticatedGcpServiceAddress.create(
              "us-central1-dataflowstreaming-pa.googleapis.com",
              HostAndPort.fromParts("2001:db8:0:bac5:0:0:fed0:81a2", 12345)));
  private static final WindmillServiceAddress DIRECT_IPV6_ADDRESS_2 =
      WindmillServiceAddress.create(
          AuthenticatedGcpServiceAddress.create(
              "us-central1-dataflowstreaming-pa.googleapis.com",
              HostAndPort.fromParts("2001:db8:0:bac5:0:0:fed0:82a3", 12345)));

  private static final GetWorkBudget DIRECT_PATH_BUDGET =
      GetWorkBudget.builder().setItems(10).setBytes(100).build();
  private static final GetWorkBudget FALLBACK_BUDGET =
      GetWorkBudget.builder().setItems(400).setBytes(120L << 20).build();

  private GrpcWindmillStreamFactory mockStreamFactory;
  private ChannelCachingStubFactory mockStubFactory;
  private GetWorkBudgetDistributor mockBudgetDistributor;
  private AtomicReference<Consumer<WindmillEndpoints>> metadataConsumerRef;
  private Map<String, GetWorkStream> workStreamsByToken;
  private List<Boolean> directPathActiveChanges;
  private AtomicBoolean directPathActive;
  private List<Boolean> directPathStateAtBudgetSupply;
  private AtomicReference<Runnable> onPathSwitchHook;
  private FanOutStreamingEngineWorkerHarness harness;

  @Before
  public void setUp() {
    mockStreamFactory = mock(GrpcWindmillStreamFactory.class);
    mockStubFactory = mock(ChannelCachingStubFactory.class);
    mockBudgetDistributor = mock(GetWorkBudgetDistributor.class);
    metadataConsumerRef = new AtomicReference<>();
    workStreamsByToken = new ConcurrentHashMap<>();
    directPathActiveChanges = new ArrayList<>();
    directPathActive = new AtomicBoolean(true);
    directPathStateAtBudgetSupply = new ArrayList<>();
    onPathSwitchHook = new AtomicReference<>(() -> {});

    GetWorkerMetadataStream mockMetadataStream = mock(GetWorkerMetadataStream.class);
    doAnswer(
            invocation -> {
              metadataConsumerRef.set(invocation.getArgument(1));
              return mockMetadataStream;
            })
        .when(mockStreamFactory)
        .createGetWorkerMetadataStream(any(), any());
    when(mockStreamFactory.createDirectGetWorkStream(any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            inv -> {
              WindmillConnection connection = inv.getArgument(0);
              GetWorkStream stream = mock(GetWorkStream.class);
              workStreamsByToken.put(connection.backendWorkerToken(), stream);
              return stream;
            });
    when(mockStreamFactory.createDirectGetDataStream(any()))
        .thenAnswer(inv -> mock(GetDataStream.class));
    when(mockStreamFactory.createDirectCommitWorkStream(any()))
        .thenAnswer(inv -> mock(CommitWorkStream.class));

    WorkItemScheduler noOpScheduler =
        (workItem, size, watermarks, context, drainMode, finalizeIds, latencies) -> {};
    harness =
        FanOutStreamingEngineWorkerHarness.forTesting(
            JOB_HEADER,
            () -> {
              directPathStateAtBudgetSupply.add(directPathActive.get());
              return DIRECT_PATH_BUDGET;
            },
            () -> FALLBACK_BUDGET,
            isDirectPath -> {
              directPathActive.set(isDirectPath);
              directPathActiveChanges.add(isDirectPath);
              onPathSwitchHook.get().run();
            },
            mockStreamFactory,
            noOpScheduler,
            mockStubFactory,
            mockBudgetDistributor,
            mock(GrpcDispatcherClient.class),
            ignored -> mock(WorkCommitter.class),
            new ThrottlingGetDataMetricTracker(mock(MemoryMonitor.class)));
  }

  @After
  public void tearDown() {
    if (harness != null) {
      harness.shutdown();
    }
  }

  private void deliverMetadata(
      long version,
      WindmillEndpoints.Type type,
      ImmutableSet<Endpoint> workEndpoints,
      ImmutableMap<String, Endpoint> globalDataEndpoints) {
    metadataConsumerRef
        .get()
        .accept(
            WindmillEndpoints.builder()
                .setVersion(version)
                .setType(type)
                .setWindmillEndpoints(workEndpoints)
                .setGlobalDataEndpoints(globalDataEndpoints)
                .build());
  }

  @Test
  public void testCloudPathToDirectPathTransitionDoesNotEvictSharedGlobalDataChannel() {
    Endpoint cloudWorkEndpoint =
        Endpoint.builder()
            .setDirectEndpoint(DISPATCHER_ADDRESS)
            .setWorkerToken("cloud_token")
            .build();
    Endpoint globalDataEndpoint = Endpoint.builder().setDirectEndpoint(DISPATCHER_ADDRESS).build();

    deliverMetadata(
        1L,
        WindmillEndpoints.Type.CLOUDPATH,
        ImmutableSet.of(cloudWorkEndpoint),
        ImmutableMap.of("side_input_tag", globalDataEndpoint));

    GetDataStream initialGlobalDataStream =
        harness.currentBackends().globalDataStreams().get("side_input_tag").stream();

    // Transition work endpoints to DirectPath IPv6 while global_data_endpoints continues pointing
    // to DISPATCHER_ADDRESS.
    Endpoint directWorkEndpoint =
        Endpoint.builder()
            .setDirectEndpoint(DIRECT_IPV6_ADDRESS_1)
            .setWorkerToken("direct_token_1")
            .build();
    deliverMetadata(
        1L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(directWorkEndpoint),
        ImmutableMap.of("side_input_tag", globalDataEndpoint));

    // DISPATCHER_ADDRESS is still referenced by global_data_endpoints and must NOT be evicted,
    // while the displaced cloud work stream must be closed and removed.
    verify(mockStubFactory, never()).remove(eq(DISPATCHER_ADDRESS));
    verify(workStreamsByToken.get("cloud_token"), times(1)).shutdown();
    verify(workStreamsByToken.get("direct_token_1"), never()).shutdown();
    assertThat(harness.currentBackends().windmillStreams().keySet())
        .containsExactly(directWorkEndpoint);
    assertThat(harness.currentBackends().globalDataStreams().get("side_input_tag").stream())
        .isSameInstanceAs(initialGlobalDataStream);
    verify(initialGlobalDataStream, never()).shutdown();
  }

  @Test
  public void testWorkEndpointSharingAddressClosesDisplacedStreamWithoutEvictingChannel() {
    Endpoint keptEndpoint =
        Endpoint.builder()
            .setDirectEndpoint(DISPATCHER_ADDRESS)
            .setWorkerToken("token_kept")
            .build();
    Endpoint removedEndpoint =
        Endpoint.builder()
            .setDirectEndpoint(DISPATCHER_ADDRESS)
            .setWorkerToken("token_removed")
            .build();

    deliverMetadata(
        1L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(keptEndpoint, removedEndpoint),
        ImmutableMap.of());

    WindmillStreamSender keptSender = harness.currentBackends().windmillStreams().get(keptEndpoint);

    deliverMetadata(
        2L, WindmillEndpoints.Type.DIRECTPATH, ImmutableSet.of(keptEndpoint), ImmutableMap.of());

    verify(workStreamsByToken.get("token_removed"), times(1)).shutdown();
    verify(workStreamsByToken.get("token_kept"), never()).shutdown();
    verify(mockStubFactory, never()).remove(eq(DISPATCHER_ADDRESS));
    assertThat(harness.currentBackends().windmillStreams())
        .containsExactly(keptEndpoint, keptSender);
  }

  @Test
  public void testGlobalDataEndpointReassignmentAndTagRemovalClosesStaleStreams() {
    Endpoint endpoint1 = Endpoint.builder().setDirectEndpoint(DIRECT_IPV6_ADDRESS_1).build();
    Endpoint endpoint2 = Endpoint.builder().setDirectEndpoint(DIRECT_IPV6_ADDRESS_2).build();
    Endpoint endpointDispatcher = Endpoint.builder().setDirectEndpoint(DISPATCHER_ADDRESS).build();

    deliverMetadata(
        1L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(),
        ImmutableMap.of(
            "tag_reassigned", endpoint1,
            "tag_removed_sharing_endpoint", endpoint1,
            "tag_unchanged", endpointDispatcher));

    GetDataStream oldReassignedStream =
        harness.currentBackends().globalDataStreams().get("tag_reassigned").stream();
    GetDataStream removedTagStream =
        harness.currentBackends().globalDataStreams().get("tag_removed_sharing_endpoint").stream();
    GetDataStream unchangedStream =
        harness.currentBackends().globalDataStreams().get("tag_unchanged").stream();

    AtomicInteger closedCount = new AtomicInteger();
    AtomicInteger closedCountAtEviction = new AtomicInteger(-1);
    doAnswer(
            inv -> {
              closedCount.incrementAndGet();
              return null;
            })
        .when(oldReassignedStream)
        .shutdown();
    doAnswer(
            inv -> {
              closedCount.incrementAndGet();
              return null;
            })
        .when(removedTagStream)
        .shutdown();
    doAnswer(
            inv -> {
              closedCountAtEviction.set(closedCount.get());
              return null;
            })
        .when(mockStubFactory)
        .remove(eq(DIRECT_IPV6_ADDRESS_1));

    // Update: tag_reassigned moves from endpoint1 -> endpoint2, tag_removed_sharing_endpoint is
    // removed, tag_unchanged stays on endpointDispatcher.
    deliverMetadata(
        2L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(),
        ImmutableMap.of(
            "tag_reassigned", endpoint2,
            "tag_unchanged", endpointDispatcher));

    verify(oldReassignedStream, times(1)).shutdown();
    verify(removedTagStream, times(1)).shutdown();
    verify(unchangedStream, never()).shutdown();
    verify(mockStubFactory, times(1)).remove(eq(DIRECT_IPV6_ADDRESS_1));
    verify(mockStubFactory, never()).remove(eq(DISPATCHER_ADDRESS));
    assertThat(closedCountAtEviction.get()).isEqualTo(2);

    GetDataStream newReassignedStream =
        harness.currentBackends().globalDataStreams().get("tag_reassigned").stream();
    assertThat(newReassignedStream).isNotSameInstanceAs(oldReassignedStream);
    assertThat(harness.currentBackends().globalDataStreams().get("tag_unchanged").stream())
        .isSameInstanceAs(unchangedStream);
    assertThat(harness.currentBackends().globalDataStreams())
        .doesNotContainKey("tag_removed_sharing_endpoint");
  }

  @Test
  public void testGlobalDataEndpointUpdatePublishesNewSendersBeforeClosingDisplacedStreams() {
    Endpoint endpoint1 = Endpoint.builder().setDirectEndpoint(DIRECT_IPV6_ADDRESS_1).build();
    Endpoint endpoint2 = Endpoint.builder().setDirectEndpoint(DIRECT_IPV6_ADDRESS_2).build();

    deliverMetadata(
        1L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(),
        ImmutableMap.of(
            "tag_reassigned", endpoint1,
            "tag_removed", endpoint1));

    GlobalDataStreamSender oldReassignedSender =
        harness.currentBackends().globalDataStreams().get("tag_reassigned");
    GetDataStream oldReassignedStream = oldReassignedSender.stream();

    AtomicReference<GlobalDataStreamSender> senderSeenDuringShutdown = new AtomicReference<>();
    AtomicReference<Boolean> removedTagPresentDuringShutdown = new AtomicReference<>();
    doAnswer(
            invocation -> {
              senderSeenDuringShutdown.set(
                  harness.currentBackends().globalDataStreams().get("tag_reassigned"));
              removedTagPresentDuringShutdown.set(
                  harness.currentBackends().globalDataStreams().containsKey("tag_removed"));
              return null;
            })
        .when(oldReassignedStream)
        .shutdown();

    deliverMetadata(
        2L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(),
        ImmutableMap.of("tag_reassigned", endpoint2));

    verify(oldReassignedStream, times(1)).shutdown();
    assertThat(senderSeenDuringShutdown.get()).isNotNull();
    assertThat(senderSeenDuringShutdown.get()).isNotSameInstanceAs(oldReassignedSender);
    assertThat(senderSeenDuringShutdown.get().endpoint()).isEqualTo(endpoint2);
    assertThat(removedTagPresentDuringShutdown.get()).isFalse();
  }

  @Test
  public void testWorkEndpointUpdatePublishesNewBackendsBeforeClosingDisplacedStreams() {
    Endpoint oldEndpoint =
        Endpoint.builder()
            .setDirectEndpoint(DIRECT_IPV6_ADDRESS_1)
            .setWorkerToken("old_worker")
            .build();
    Endpoint newEndpoint =
        Endpoint.builder()
            .setDirectEndpoint(DIRECT_IPV6_ADDRESS_2)
            .setWorkerToken("new_worker")
            .build();

    AtomicInteger budgetDistributions = new AtomicInteger();
    doAnswer(
            invocation -> {
              budgetDistributions.incrementAndGet();
              return null;
            })
        .when(mockBudgetDistributor)
        .distributeBudget(any(), any());

    deliverMetadata(
        1L, WindmillEndpoints.Type.DIRECTPATH, ImmutableSet.of(oldEndpoint), ImmutableMap.of());

    GetWorkStream oldWorkStream = workStreamsByToken.get("old_worker");
    AtomicReference<ImmutableSet<Endpoint>> workEndpointsSeenDuringShutdown =
        new AtomicReference<>();
    AtomicInteger budgetDistributionsAtShutdown = new AtomicInteger(-1);
    doAnswer(
            invocation -> {
              workEndpointsSeenDuringShutdown.set(
                  harness.currentBackends().windmillStreams().keySet());
              budgetDistributionsAtShutdown.set(budgetDistributions.get());
              return null;
            })
        .when(oldWorkStream)
        .shutdown();

    deliverMetadata(
        2L, WindmillEndpoints.Type.DIRECTPATH, ImmutableSet.of(newEndpoint), ImmutableMap.of());

    verify(oldWorkStream, times(1)).shutdown();
    assertThat(workEndpointsSeenDuringShutdown.get()).containsExactly(newEndpoint);
    assertThat(budgetDistributionsAtShutdown.get()).isEqualTo(2);
  }

  @Test
  public void testRemovingOneGlobalDataTagSharingEndpointPreservesRemainingTagAndChannel() {
    Endpoint endpointDispatcher = Endpoint.builder().setDirectEndpoint(DISPATCHER_ADDRESS).build();

    deliverMetadata(
        1L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(),
        ImmutableMap.of(
            "tag_kept", endpointDispatcher,
            "tag_removed", endpointDispatcher));

    GetDataStream keptStream =
        harness.currentBackends().globalDataStreams().get("tag_kept").stream();
    GetDataStream removedStream =
        harness.currentBackends().globalDataStreams().get("tag_removed").stream();

    deliverMetadata(
        2L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(),
        ImmutableMap.of("tag_kept", endpointDispatcher));

    verify(removedStream, times(1)).shutdown();
    verify(keptStream, never()).shutdown();
    verify(mockStubFactory, never()).remove(eq(DISPATCHER_ADDRESS));
    assertThat(harness.currentBackends().globalDataStreams().get("tag_kept").stream())
        .isSameInstanceAs(keptStream);
    assertThat(harness.currentBackends().globalDataStreams()).doesNotContainKey("tag_removed");
  }

  @Test
  public void testGlobalDataStreamConnectionRefetchesStubDynamically() {
    CloudWindmillServiceV1Alpha1Stub initialStub =
        CloudWindmillServiceV1Alpha1Grpc.newStub(mock(Channel.class));
    CloudWindmillServiceV1Alpha1Stub refreshedStub =
        CloudWindmillServiceV1Alpha1Grpc.newStub(mock(Channel.class));
    when(mockStubFactory.createWindmillServiceStub(DISPATCHER_ADDRESS))
        .thenReturn(initialStub, refreshedStub);

    Endpoint globalDataEndpoint = Endpoint.builder().setDirectEndpoint(DISPATCHER_ADDRESS).build();
    deliverMetadata(
        1L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(),
        ImmutableMap.of("side_input_tag", globalDataEndpoint));

    ArgumentCaptor<WindmillConnection> connectionCaptor =
        ArgumentCaptor.forClass(WindmillConnection.class);
    verify(mockStreamFactory, times(1)).createDirectGetDataStream(connectionCaptor.capture());

    WindmillConnection connection = connectionCaptor.getValue();
    assertThat(connection.currentStub()).isSameInstanceAs(initialStub);
    assertThat(connection.currentStub()).isSameInstanceAs(refreshedStub);
    verify(mockStubFactory, times(2)).createWindmillServiceStub(eq(DISPATCHER_ADDRESS));
  }

  @Test
  public void testMetadataDeliveredAfterShutdownIsIgnoredWithoutException() {
    harness.shutdown();

    Endpoint endpoint =
        Endpoint.builder()
            .setDirectEndpoint(DIRECT_IPV6_ADDRESS_1)
            .setWorkerToken("post_shutdown_worker")
            .build();
    deliverMetadata(
        10L, WindmillEndpoints.Type.DIRECTPATH, ImmutableSet.of(endpoint), ImmutableMap.of());

    assertThat(harness.currentBackends().windmillStreams()).isEmpty();
  }

  @Test
  public void testDispatcherFallback_usesLegacyBudgetAndSwitchesModeAndSkipsRefresh() {
    Endpoint direct1 =
        Endpoint.builder()
            .setDirectEndpoint(DIRECT_IPV6_ADDRESS_1)
            .setWorkerToken("direct_token_1")
            .build();
    Endpoint direct2 =
        Endpoint.builder()
            .setDirectEndpoint(DIRECT_IPV6_ADDRESS_2)
            .setWorkerToken("direct_token_2")
            .build();
    // 1. DirectPath backends use the injected distributor and support periodic refreshBudget().
    deliverMetadata(
        1L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(direct1, direct2),
        ImmutableMap.of());
    assertThat(directPathActiveChanges).isEmpty();
    verify(mockBudgetDistributor, times(1)).distributeBudget(any(), eq(DIRECT_PATH_BUDGET));

    harness.refreshBudget();
    verify(mockBudgetDistributor, times(2)).distributeBudget(any(), eq(DIRECT_PATH_BUDGET));

    // 2. Dispatcher fallback (no workerToken) flips mode to legacy, distributes FALLBACK_BUDGET
    // directly without calling the active-aware distributor, and makes refreshBudget() a no-op.
    Endpoint dispatcherFallback = Endpoint.builder().setDirectEndpoint(DISPATCHER_ADDRESS).build();
    deliverMetadata(
        2L,
        WindmillEndpoints.Type.CLOUDPATH,
        ImmutableSet.of(dispatcherFallback),
        ImmutableMap.of());
    assertThat(directPathActiveChanges).containsExactly(false);
    verify(mockBudgetDistributor, times(2)).distributeBudget(any(), any());
    GetWorkStream fallbackStream = workStreamsByToken.get("");
    assertThat(fallbackStream).isNotNull();
    verify(fallbackStream, times(1)).setBudget(FALLBACK_BUDGET);

    harness.refreshBudget();
    verify(mockBudgetDistributor, times(2)).distributeBudget(any(), any());
    verify(fallbackStream, times(1)).setBudget(any());

    // 3. Transient empty endpoints do not flap executor mode (isDispatcherFallback is false for an
    // empty set, so the distributor receives the empty collection as usual).
    deliverMetadata(3L, WindmillEndpoints.Type.CLOUDPATH, ImmutableSet.of(), ImmutableMap.of());
    assertThat(directPathActiveChanges).containsExactly(false);
    verify(mockBudgetDistributor, times(3)).distributeBudget(any(), eq(DIRECT_PATH_BUDGET));

    // 4. Recovery back to DirectPath restores DirectPath mode BEFORE reading the budget supplier,
    // and resumes both active-aware distribution and refreshBudget().
    directPathStateAtBudgetSupply.clear();
    deliverMetadata(
        4L, WindmillEndpoints.Type.DIRECTPATH, ImmutableSet.of(direct1), ImmutableMap.of());
    assertThat(directPathActiveChanges).containsExactly(false, true).inOrder();
    assertThat(directPathStateAtBudgetSupply).containsExactly(true);
    verify(mockBudgetDistributor, times(4)).distributeBudget(any(), eq(DIRECT_PATH_BUDGET));

    harness.refreshBudget();
    verify(mockBudgetDistributor, times(5)).distributeBudget(any(), eq(DIRECT_PATH_BUDGET));
  }

  @Test
  public void testDispatcherFallback_limitSwitchIsAtomicWithBackendsForConcurrentRefresh()
      throws Exception {
    Endpoint direct1 =
        Endpoint.builder()
            .setDirectEndpoint(DIRECT_IPV6_ADDRESS_1)
            .setWorkerToken("direct_token_1")
            .build();
    deliverMetadata(
        1L, WindmillEndpoints.Type.DIRECTPATH, ImmutableSet.of(direct1), ImmutableMap.of());
    verify(mockBudgetDistributor, times(1)).distributeBudget(any(), any());

    // While the executor limits switch to the fallback path, a concurrent refresh must wait for the
    // fallback backends instead of distributing the new targets to the outgoing DirectPath streams.
    Thread refreshThread = new Thread(harness::refreshBudget);
    AtomicReference<Thread.State> refreshStateDuringSwitch = new AtomicReference<>();
    onPathSwitchHook.set(
        () -> {
          refreshThread.start();
          long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
          Thread.State state = refreshThread.getState();
          while (state != Thread.State.BLOCKED
              && state != Thread.State.TERMINATED
              && System.nanoTime() - deadlineNanos < 0) {
            Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
            state = refreshThread.getState();
          }
          refreshStateDuringSwitch.set(state);
        });
    deliverMetadata(
        2L,
        WindmillEndpoints.Type.CLOUDPATH,
        ImmutableSet.of(Endpoint.builder().setDirectEndpoint(DISPATCHER_ADDRESS).build()),
        ImmutableMap.of());
    refreshThread.join(TimeUnit.SECONDS.toMillis(30));

    assertThat(refreshStateDuringSwitch.get()).isEqualTo(Thread.State.BLOCKED);
    assertThat(refreshThread.isAlive()).isFalse();
    verify(mockBudgetDistributor, times(1)).distributeBudget(any(), any());
  }

  @Test
  public void testMixedTokenedAndTokenlessEndpoints_staysDirectPathAndKeepsRefreshing() {
    Endpoint direct1 =
        Endpoint.builder()
            .setDirectEndpoint(DIRECT_IPV6_ADDRESS_1)
            .setWorkerToken("direct_token_1")
            .build();
    Endpoint tokenless = Endpoint.builder().setDirectEndpoint(DISPATCHER_ADDRESS).build();

    deliverMetadata(
        1L,
        WindmillEndpoints.Type.DIRECTPATH,
        ImmutableSet.of(direct1, tokenless),
        ImmutableMap.of());
    assertThat(directPathActiveChanges).isEmpty();
    verify(mockBudgetDistributor, times(1)).distributeBudget(any(), eq(DIRECT_PATH_BUDGET));

    // The tokened stream does not extend on receive, so it must keep getting budget refreshes.
    harness.refreshBudget();
    verify(mockBudgetDistributor, times(2)).distributeBudget(any(), eq(DIRECT_PATH_BUDGET));
  }
}
