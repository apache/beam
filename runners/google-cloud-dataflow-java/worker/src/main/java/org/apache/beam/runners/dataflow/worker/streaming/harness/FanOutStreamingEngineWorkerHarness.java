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

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.net.HostAndPort;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map.Entry;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.CheckReturnValue;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.beam.repackaged.core.org.apache.commons.lang3.tuple.Pair;
import org.apache.beam.runners.dataflow.worker.windmill.CloudWindmillServiceV1Alpha1Grpc.CloudWindmillServiceV1Alpha1Stub;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.GetWorkRequest;
import org.apache.beam.runners.dataflow.worker.windmill.Windmill.JobHeader;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillConnection;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillEndpoints;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillEndpoints.Endpoint;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillServiceAddress;
import org.apache.beam.runners.dataflow.worker.windmill.client.WindmillStream;
import org.apache.beam.runners.dataflow.worker.windmill.client.WindmillStream.GetDataStream;
import org.apache.beam.runners.dataflow.worker.windmill.client.WindmillStream.GetWorkerMetadataStream;
import org.apache.beam.runners.dataflow.worker.windmill.client.commits.WorkCommitter;
import org.apache.beam.runners.dataflow.worker.windmill.client.getdata.StreamGetDataClient;
import org.apache.beam.runners.dataflow.worker.windmill.client.getdata.ThrottlingGetDataMetricTracker;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.GrpcDispatcherClient;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.GrpcWindmillStreamFactory;
import org.apache.beam.runners.dataflow.worker.windmill.client.grpc.stubs.ChannelCachingStubFactory;
import org.apache.beam.runners.dataflow.worker.windmill.work.WorkItemScheduler;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudget;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudgetDistributor;
import org.apache.beam.runners.dataflow.worker.windmill.work.budget.GetWorkBudgetDistributors;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.util.MoreFutures;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link StreamingWorkerHarness} implementation that manages fan out to multiple backend
 * destinations. Given a {@link GetWorkBudget}, divides the budget and starts the {@link
 * WindmillStream.GetWorkStream}(s).
 */
@Internal
@CheckReturnValue
@ThreadSafe
public final class FanOutStreamingEngineWorkerHarness implements StreamingWorkerHarness {
  private static final Logger LOG =
      LoggerFactory.getLogger(FanOutStreamingEngineWorkerHarness.class);
  private static final String WORKER_METADATA_CONSUMER_THREAD_NAME =
      "WindmillWorkerMetadataConsumerThread";
  private static final String STREAM_MANAGER_THREAD_NAME = "WindmillStreamManager-%d";
  private static final GetWorkBudgetDistributor FALLBACK_BUDGET_DISTRIBUTOR =
      GetWorkBudgetDistributors.distributeEvenly();

  private final JobHeader jobHeader;
  private final GrpcWindmillStreamFactory streamFactory;
  private final WorkItemScheduler workItemScheduler;
  private final ChannelCachingStubFactory channelCachingStubFactory;
  private final GrpcDispatcherClient dispatcherClient;
  private final GetWorkBudgetDistributor getWorkBudgetDistributor;
  private final Supplier<GetWorkBudget> totalGetWorkBudgetSupplier;
  private final Supplier<GetWorkBudget> fallbackGetWorkBudgetSupplier;
  private final Consumer<Boolean> onDirectPathActiveChanged;
  private final Function<WindmillStream.CommitWorkStream, WorkCommitter> workCommitterFactory;
  private final ThrottlingGetDataMetricTracker getDataMetricTracker;
  private final ExecutorService windmillStreamManager;
  private final ExecutorService workerMetadataConsumer;
  private final Object metadataLock = new Object();

  /**
   * Serializes budget distribution so a refresh cannot distribute a stale backend set after an
   * endpoint update. Never acquire {@code this} or {@link #metadataLock} while holding it. The
   * budget suppliers, the distributor and {@code onDirectPathActiveChanged} run while it is held,
   * so they must not acquire {@code this} or {@link #metadataLock} or call back into this harness.
   */
  private final Object budgetDistributionLock = new Object();

  /** Writes are guarded by synchronization, reads are lock free. */
  private final AtomicReference<StreamingEngineBackends> backends;

  @GuardedBy("this")
  private long activeMetadataVersion;

  @GuardedBy("metadataLock")
  private long pendingMetadataVersion;

  @GuardedBy("this")
  private WindmillEndpoints.Type activeMetadataType;

  @GuardedBy("metadataLock")
  private WindmillEndpoints.Type pendingMetadataType;

  @GuardedBy("metadataLock")
  private boolean isShutdown;

  @GuardedBy("this")
  private boolean started;

  @GuardedBy("this")
  private boolean dispatcherFallbackActive;

  @GuardedBy("this")
  private @Nullable GetWorkerMetadataStream getWorkerMetadataStream = null;

  private FanOutStreamingEngineWorkerHarness(
      JobHeader jobHeader,
      Supplier<GetWorkBudget> totalGetWorkBudgetSupplier,
      Supplier<GetWorkBudget> fallbackGetWorkBudgetSupplier,
      Consumer<Boolean> onDirectPathActiveChanged,
      GrpcWindmillStreamFactory streamFactory,
      WorkItemScheduler workItemScheduler,
      ChannelCachingStubFactory channelCachingStubFactory,
      GetWorkBudgetDistributor getWorkBudgetDistributor,
      GrpcDispatcherClient dispatcherClient,
      Function<WindmillStream.CommitWorkStream, WorkCommitter> workCommitterFactory,
      ThrottlingGetDataMetricTracker getDataMetricTracker,
      ExecutorService workerMetadataConsumer) {
    this.jobHeader = jobHeader;
    this.getDataMetricTracker = getDataMetricTracker;
    this.started = false;
    this.dispatcherFallbackActive = false;
    this.isShutdown = false;
    this.streamFactory = streamFactory;
    this.workItemScheduler = workItemScheduler;
    this.backends = new AtomicReference<>(StreamingEngineBackends.EMPTY);
    this.channelCachingStubFactory = channelCachingStubFactory;
    this.dispatcherClient = dispatcherClient;
    this.windmillStreamManager =
        Executors.newCachedThreadPool(
            new ThreadFactoryBuilder()
                .setDaemon(true)
                .setNameFormat(STREAM_MANAGER_THREAD_NAME)
                .build());
    this.workerMetadataConsumer = workerMetadataConsumer;
    this.getWorkBudgetDistributor = getWorkBudgetDistributor;
    this.totalGetWorkBudgetSupplier = totalGetWorkBudgetSupplier;
    this.fallbackGetWorkBudgetSupplier = fallbackGetWorkBudgetSupplier;
    this.onDirectPathActiveChanged = onDirectPathActiveChanged;
    this.activeMetadataVersion = Long.MIN_VALUE;
    this.activeMetadataType = WindmillEndpoints.Type.UNKNOWN;
    this.pendingMetadataType = WindmillEndpoints.Type.UNKNOWN;
    this.workCommitterFactory = workCommitterFactory;
  }

  /**
   * Creates an instance of {@link FanOutStreamingEngineWorkerHarness} in a non-started state.
   *
   * @implNote Does not block the calling thread. Callers must explicitly call {@link #start()}.
   */
  public static FanOutStreamingEngineWorkerHarness create(
      JobHeader jobHeader,
      Supplier<GetWorkBudget> totalGetWorkBudgetSupplier,
      Supplier<GetWorkBudget> fallbackGetWorkBudgetSupplier,
      Consumer<Boolean> onDirectPathActiveChanged,
      GrpcWindmillStreamFactory streamingEngineStreamFactory,
      WorkItemScheduler processWorkItem,
      ChannelCachingStubFactory channelCachingStubFactory,
      GetWorkBudgetDistributor getWorkBudgetDistributor,
      GrpcDispatcherClient dispatcherClient,
      Function<WindmillStream.CommitWorkStream, WorkCommitter> workCommitterFactory,
      ThrottlingGetDataMetricTracker getDataMetricTracker) {
    return new FanOutStreamingEngineWorkerHarness(
        jobHeader,
        totalGetWorkBudgetSupplier,
        fallbackGetWorkBudgetSupplier,
        onDirectPathActiveChanged,
        streamingEngineStreamFactory,
        processWorkItem,
        channelCachingStubFactory,
        getWorkBudgetDistributor,
        dispatcherClient,
        workCommitterFactory,
        getDataMetricTracker,
        Executors.newSingleThreadExecutor(
            new ThreadFactoryBuilder()
                .setDaemon(true)
                .setNameFormat(WORKER_METADATA_CONSUMER_THREAD_NAME)
                .build()));
  }

  @VisibleForTesting
  static FanOutStreamingEngineWorkerHarness forTesting(
      JobHeader jobHeader,
      Supplier<GetWorkBudget> totalGetWorkBudgetSupplier,
      Supplier<GetWorkBudget> fallbackGetWorkBudgetSupplier,
      Consumer<Boolean> onDirectPathActiveChanged,
      GrpcWindmillStreamFactory streamFactory,
      WorkItemScheduler processWorkItem,
      ChannelCachingStubFactory stubFactory,
      GetWorkBudgetDistributor getWorkBudgetDistributor,
      GrpcDispatcherClient dispatcherClient,
      Function<WindmillStream.CommitWorkStream, WorkCommitter> workCommitterFactory,
      ThrottlingGetDataMetricTracker getDataMetricTracker) {
    FanOutStreamingEngineWorkerHarness fanOutStreamingEngineWorkProvider =
        new FanOutStreamingEngineWorkerHarness(
            jobHeader,
            totalGetWorkBudgetSupplier,
            fallbackGetWorkBudgetSupplier,
            onDirectPathActiveChanged,
            streamFactory,
            processWorkItem,
            stubFactory,
            getWorkBudgetDistributor,
            dispatcherClient,
            workCommitterFactory,
            getDataMetricTracker,
            // Run the workerMetadataConsumer on the direct calling thread to remove waiting and
            // make unit tests more deterministic as we do not have to worry about network IO being
            // blocked by the consumeWorkerMetadata() task. Test suites run in different
            // environments and non-determinism has lead to past flakiness. See
            // https://github.com/apache/beam/issues/28957.
            MoreExecutors.newDirectExecutorService());
    fanOutStreamingEngineWorkProvider.start();
    return fanOutStreamingEngineWorkProvider;
  }

  @Override
  public synchronized void start() {
    Preconditions.checkState(!started, "FanOutStreamingEngineWorkerHarness cannot start twice.");
    getWorkerMetadataStream =
        streamFactory.createGetWorkerMetadataStream(
            dispatcherClient::getWindmillMetadataServiceStubBlocking, this::consumeWorkerMetadata);
    getWorkerMetadataStream.start();
    started = true;
  }

  public ImmutableSet<HostAndPort> currentWindmillEndpoints() {
    return backends.get().windmillStreams().keySet().stream()
        .map(Endpoint::directEndpoint)
        .filter(Optional::isPresent)
        .map(Optional::get)
        .map(WindmillServiceAddress::getServiceAddress)
        .collect(toImmutableSet());
  }

  /**
   * Fetches {@link GetDataStream} mapped to globalDataKey if or throws {@link
   * NoSuchElementException} if one is not found.
   */
  private GetDataStream getGlobalDataStream(String globalDataKey) {
    return Optional.ofNullable(backends.get().globalDataStreams().get(globalDataKey))
        .map(GlobalDataStreamSender::stream)
        .orElseThrow(
            () -> new NoSuchElementException("No endpoint for global data tag: " + globalDataKey));
  }

  @VisibleForTesting
  @Override
  public synchronized void shutdown() {
    Preconditions.checkState(started, "FanOutStreamingEngineWorkerHarness never started.");
    synchronized (metadataLock) {
      if (isShutdown) {
        return;
      }
      isShutdown = true;
    }
    Preconditions.checkNotNull(getWorkerMetadataStream).shutdown();
    workerMetadataConsumer.shutdownNow();
    // Both shutdown() and consumeWindmillWorkerEndpoints() are synchronized on this, so no
    // metadata update can be in flight here, and any queued task that acquires this later will
    // observe isShutdown and return immediately.
    // Close all the streams blocking until this completes to not leak resources.
    closeStreamsNotIn(backends.get(), WindmillEndpoints.none()).join();
    channelCachingStubFactory.shutdown();

    try {
      Preconditions.checkNotNull(getWorkerMetadataStream).awaitTermination(10, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.warn("Interrupted waiting for GetWorkerMetadataStream to shutdown.", e);
    }

    windmillStreamManager.shutdown();
    boolean isStreamManagerShutdown = false;
    try {
      isStreamManagerShutdown = windmillStreamManager.awaitTermination(30, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOG.warn("Interrupted waiting for windmillStreamManager to shutdown.", e);
    }
    if (!isStreamManagerShutdown) {
      windmillStreamManager.shutdownNow();
    }
  }

  private void consumeWorkerMetadata(WindmillEndpoints windmillEndpoints) {
    synchronized (metadataLock) {
      if (isShutdown) {
        return;
      }
      // Only process versions greater than what we currently have to prevent double processing of
      // metadata. workerMetadataConsumer is single-threaded so we maintain ordering.
      // The endpoints are also consumed if the version is the same but the type of endpoints
      // sent by the server has changed.
      if (windmillEndpoints.version() > pendingMetadataVersion
          || (windmillEndpoints.type() != WindmillEndpoints.Type.UNKNOWN
              && windmillEndpoints.type() != pendingMetadataType)) {
        pendingMetadataVersion = windmillEndpoints.version();
        pendingMetadataType = windmillEndpoints.type();
        workerMetadataConsumer.execute(() -> consumeWindmillWorkerEndpoints(windmillEndpoints));
      }
    }
  }

  private synchronized void consumeWindmillWorkerEndpoints(WindmillEndpoints newWindmillEndpoints) {
    // Since this is run on a single threaded executor, multiple versions of the metadata maybe
    // queued up while a previous version of the windmillEndpoints were being consumed. Only consume
    // the endpoints if they are the most current version.
    synchronized (metadataLock) {
      if (isShutdown
          || newWindmillEndpoints.version() < pendingMetadataVersion
          || newWindmillEndpoints.type() != pendingMetadataType) {
        return;
      }
    }

    LOG.info(
        "Consuming new endpoints. previous metadata version: {}, current metadata version: {}, "
            + "windmill endpoint count: {}, global data endpoint count: {}, "
            + "previous endpoint type: {}, current endpoint type: {}",
        activeMetadataVersion,
        newWindmillEndpoints.version(),
        newWindmillEndpoints.windmillEndpoints().size(),
        newWindmillEndpoints.globalDataEndpoints().size(),
        activeMetadataType,
        newWindmillEndpoints.type());
    StreamingEngineBackends previousBackends = backends.get();
    ImmutableMap<String, GlobalDataStreamSender> newGlobalDataStreams =
        createNewGlobalDataStreams(
            previousBackends.globalDataStreams(), newWindmillEndpoints.globalDataEndpoints());
    ImmutableMap<Endpoint, WindmillStreamSender> newStreams =
        createAndStartNewStreams(
                previousBackends.windmillStreams(), newWindmillEndpoints.windmillEndpoints())
            .join();
    boolean isDispatcherFallback = isDispatcherFallback(newWindmillEndpoints.windmillEndpoints());
    StreamingEngineBackends newBackends =
        StreamingEngineBackends.builder()
            .setWindmillStreams(newStreams)
            .setGlobalDataStreams(newGlobalDataStreams)
            .setIsDispatcherFallback(isDispatcherFallback)
            .build();
    // Publish the new work and global data senders and distribute budget before closing displaced
    // streams so concurrent callers do not hit closed streams and replacement streams are not
    // stalled waiting on old stream teardown. Executor limits switch under the same lock so a
    // concurrent refreshBudget() never pairs the outgoing backends with the new path's targets.
    synchronized (budgetDistributionLock) {
      if (!newWindmillEndpoints.windmillEndpoints().isEmpty()
          && isDispatcherFallback != dispatcherFallbackActive) {
        onDirectPathActiveChanged.accept(!isDispatcherFallback);
        dispatcherFallbackActive = isDispatcherFallback;
      }
      backends.set(newBackends);
      if (isDispatcherFallback) {
        FALLBACK_BUDGET_DISTRIBUTOR.distributeBudget(
            newStreams.values(), fallbackGetWorkBudgetSupplier.get());
      } else {
        getWorkBudgetDistributor.distributeBudget(
            newStreams.values(), totalGetWorkBudgetSupplier.get());
      }
    }
    activeMetadataVersion = newWindmillEndpoints.version();
    activeMetadataType = newWindmillEndpoints.type();
    closeStreamsNotIn(previousBackends, newWindmillEndpoints).join();
  }

  /**
   * Returns whether the work endpoints are the dispatcher fallback, i.e. no endpoint has a backend
   * worker token. The dispatcher sends either DirectPath backends that all have tokens or only its
   * own endpoint, so a mixed set is treated as DirectPath and its tokened streams keep their budget
   * refreshes.
   */
  private static boolean isDispatcherFallback(ImmutableSet<Endpoint> endpoints) {
    return !endpoints.isEmpty()
        && endpoints.stream()
            .allMatch(endpoint -> endpoint.workerToken().map(String::isEmpty).orElse(true));
  }

  /** Close the streams that are no longer valid asynchronously. */
  @CanIgnoreReturnValue
  private CompletableFuture<Void> closeStreamsNotIn(
      StreamingEngineBackends currentBackends, WindmillEndpoints newWindmillEndpoints) {
    // Stream closure matches Endpoint/tag while channel eviction tracks WindmillServiceAddress:
    // distinct work or global-data streams can share a host:port (e.g. dispatcher fallback or
    // multiple side-input tags), so displaced streams must close without evicting shared channels.
    List<CompletableFuture<Void>> closeFutures = new ArrayList<>();
    Set<WindmillServiceAddress> candidateEvictions = new HashSet<>();

    // 1. Close displaced work streams (keyed by Endpoint) and record their addresses as eviction
    // candidates.
    ImmutableSet<Endpoint> newWorkEndpoints = newWindmillEndpoints.windmillEndpoints();
    currentBackends
        .windmillStreams()
        .forEach(
            (endpoint, sender) -> {
              if (!newWorkEndpoints.contains(endpoint)) {
                endpoint.directEndpoint().ifPresent(candidateEvictions::add);
                closeFutures.add(
                    CompletableFuture.runAsync(
                        () -> closeStreamSender(endpoint, sender), windmillStreamManager));
              }
            });

    // 2. Close displaced global-data streams (keyed by tag -> Endpoint) and record their addresses
    // as eviction candidates. Matching per tag ensures a reassigned or removed tag still closes its
    // old sender even if another tag keeps using the same endpoint.
    ImmutableMap<String, Endpoint> newGlobalDataEndpoints =
        newWindmillEndpoints.globalDataEndpoints();
    currentBackends
        .globalDataStreams()
        .forEach(
            (tag, sender) -> {
              if (!sender.endpoint().equals(newGlobalDataEndpoints.get(tag))) {
                sender.endpoint().directEndpoint().ifPresent(candidateEvictions::add);
                closeFutures.add(
                    CompletableFuture.runAsync(
                        () -> closeStreamSender(sender.endpoint(), sender), windmillStreamManager));
              }
            });

    // 3. Retain any address still referenced by a surviving or newly added stream.
    newWorkEndpoints.forEach(
        endpoint -> endpoint.directEndpoint().ifPresent(candidateEvictions::remove));
    newGlobalDataEndpoints
        .values()
        .forEach(endpoint -> endpoint.directEndpoint().ifPresent(candidateEvictions::remove));

    // 4. Evict unused addresses only after all parallel closes complete so a faster close does not
    // shut down a channel still being closed by a sibling stream.
    return CompletableFuture.allOf(closeFutures.toArray(new CompletableFuture<?>[0]))
        .thenRun(() -> candidateEvictions.forEach(channelCachingStubFactory::remove));
  }

  private void closeStreamSender(Endpoint endpoint, StreamSender sender) {
    LOG.debug("Closing streams to endpoint={}, sender={}", endpoint, sender);
    try {
      sender.close();
      LOG.debug("Successfully closed streams to {}", endpoint);
    } catch (Exception e) {
      LOG.error("Error closing streams to endpoint={}, sender={}", endpoint, sender);
    }
  }

  private synchronized CompletableFuture<ImmutableMap<Endpoint, WindmillStreamSender>>
      createAndStartNewStreams(
          ImmutableMap<Endpoint, WindmillStreamSender> currentStreams,
          ImmutableSet<Endpoint> newWindmillEndpoints) {
    return MoreFutures.allAsList(
            newWindmillEndpoints.stream()
                .map(endpoint -> getOrCreateWindmillStreamSenderFuture(endpoint, currentStreams))
                .collect(Collectors.toList()))
        .thenApply(
            backends -> backends.stream().collect(toImmutableMap(Pair::getLeft, Pair::getRight)))
        .toCompletableFuture();
  }

  private CompletionStage<Pair<Endpoint, WindmillStreamSender>>
      getOrCreateWindmillStreamSenderFuture(
          Endpoint endpoint, ImmutableMap<Endpoint, WindmillStreamSender> currentStreams) {
    return Optional.ofNullable(currentStreams.get(endpoint))
        .map(backend -> CompletableFuture.completedFuture(Pair.of(endpoint, backend)))
        .orElseGet(
            () ->
                MoreFutures.supplyAsync(
                        () -> Pair.of(endpoint, createAndStartWindmillStreamSender(endpoint)),
                        windmillStreamManager)
                    .toCompletableFuture());
  }

  public long currentActiveCommitBytes() {
    return backends.get().windmillStreams().values().stream()
        .map(WindmillStreamSender::getCurrentActiveCommitBytes)
        .reduce(0L, Long::sum);
  }

  @VisibleForTesting
  StreamingEngineBackends currentBackends() {
    return backends.get();
  }

  private ImmutableMap<String, GlobalDataStreamSender> createNewGlobalDataStreams(
      ImmutableMap<String, GlobalDataStreamSender> currentGlobalDataStreams,
      ImmutableMap<String, Endpoint> newGlobalDataEndpoints) {
    return newGlobalDataEndpoints.entrySet().stream()
        .collect(
            toImmutableMap(
                Entry::getKey,
                keyedEndpoint ->
                    getOrCreateGlobalDataSteam(keyedEndpoint, currentGlobalDataStreams)));
  }

  private GlobalDataStreamSender getOrCreateGlobalDataSteam(
      Entry<String, Endpoint> keyedEndpoint,
      ImmutableMap<String, GlobalDataStreamSender> currentGlobalDataStreams) {
    Endpoint newEndpoint = keyedEndpoint.getValue();
    @Nullable
    GlobalDataStreamSender existingSender = currentGlobalDataStreams.get(keyedEndpoint.getKey());
    if (existingSender != null && existingSender.endpoint().equals(newEndpoint)) {
      return existingSender;
    }
    return new GlobalDataStreamSender(
        streamFactory.createDirectGetDataStream(
            WindmillConnection.from(newEndpoint, this::createWindmillStub)),
        newEndpoint);
  }

  private WindmillStreamSender createAndStartWindmillStreamSender(Endpoint endpoint) {
    GetWorkRequest.Builder getWorkRequestBuilder =
        GetWorkRequest.newBuilder()
            .setClientId(jobHeader.getClientId())
            .setJobId(jobHeader.getJobId())
            .setProjectId(jobHeader.getProjectId())
            .setWorkerId(jobHeader.getWorkerId());
    endpoint.workerToken().ifPresent(getWorkRequestBuilder::setBackendWorkerToken);

    WindmillStreamSender windmillStreamSender =
        WindmillStreamSender.create(
            WindmillConnection.from(endpoint, this::createWindmillStub),
            getWorkRequestBuilder.build(),
            GetWorkBudget.noBudget(),
            streamFactory,
            workItemScheduler,
            getDataStream ->
                StreamGetDataClient.create(
                    getDataStream, this::getGlobalDataStream, getDataMetricTracker),
            workCommitterFactory);
    windmillStreamSender.start();
    return windmillStreamSender;
  }

  private CloudWindmillServiceV1Alpha1Stub createWindmillStub(Endpoint endpoint) {
    return endpoint
        .directEndpoint()
        .map(channelCachingStubFactory::createWindmillServiceStub)
        .orElseGet(dispatcherClient::getWindmillServiceStub);
  }

  @Override
  public void refreshBudget() {
    synchronized (budgetDistributionLock) {
      StreamingEngineBackends currentBackends = backends.get();
      if (currentBackends.isDispatcherFallback()) {
        return;
      }
      getWorkBudgetDistributor.distributeBudget(
          currentBackends.windmillStreams().values(), totalGetWorkBudgetSupplier.get());
    }
  }
}
