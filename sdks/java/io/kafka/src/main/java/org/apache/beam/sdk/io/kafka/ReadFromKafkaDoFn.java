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
package org.apache.beam.sdk.io.kafka;

import static com.google.common.base.Preconditions.checkState;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.MoreObjects;
import com.google.common.base.Stopwatch;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterators;
import com.google.common.collect.PeekingIterator;
import com.google.common.io.Closeables;
import com.google.common.primitives.UnsignedLong;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.io.kafka.KafkaIO.ReadSourceDescriptors;
import org.apache.beam.sdk.io.kafka.KafkaIOUtils.MovingAvg;
import org.apache.beam.sdk.io.kafka.KafkaUnboundedReader.TimestampPolicyContext;
import org.apache.beam.sdk.io.range.OffsetRange;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Gauge;
import org.apache.beam.sdk.metrics.Lineage;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.transforms.splittabledofn.GrowableOffsetRangeTracker;
import org.apache.beam.sdk.transforms.splittabledofn.ManualWatermarkEstimator;
import org.apache.beam.sdk.transforms.splittabledofn.OffsetRangeTracker;
import org.apache.beam.sdk.transforms.splittabledofn.RestrictionTracker;
import org.apache.beam.sdk.transforms.splittabledofn.RestrictionTracker.HasProgress;
import org.apache.beam.sdk.transforms.splittabledofn.UnsplittableRestrictionTracker;
import org.apache.beam.sdk.transforms.splittabledofn.WatermarkEstimator;
import org.apache.beam.sdk.transforms.splittabledofn.WatermarkEstimators.MonotonicallyIncreasing;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.util.MemoizingPerInstantiationSerializableSupplier;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.util.SerializableSupplier;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.InvalidOffsetException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.checkerframework.checker.nullness.qual.EnsuresNonNull;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.checkerframework.checker.nullness.qual.RequiresNonNull;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A SplittableDoFn which reads from {@link KafkaSourceDescriptor} and outputs pair of {@link
 * KafkaSourceDescriptor} and {@link KafkaRecord}. By default, a {@link MonotonicallyIncreasing}
 * watermark estimator is used to track watermark.
 *
 * <p>{@link ReadFromKafkaDoFn} implements the logic of reading from Kafka. The element is a {@link
 * KafkaSourceDescriptor}, and the restriction is an {@link OffsetRange} which represents record
 * offset. A {@link GrowableOffsetRangeTracker} is used to track an {@link OffsetRange} ended with
 * {@code Long.MAX_VALUE}. For a finite range, a {@link OffsetRangeTracker} is created.
 *
 * <h4>Initial Restriction</h4>
 *
 * <p>The initial range for a {@link KafkaSourceDescriptor} is defined by {@code [startOffset,
 * Long.MAX_VALUE)} where {@code startOffset} is defined as:
 *
 * <ul>
 *   <li>the {@code startReadOffset} if {@link KafkaSourceDescriptor#getStartReadOffset} is set.
 *   <li>the first offset with a greater or equivalent timestamp if {@link
 *       KafkaSourceDescriptor#getStartReadTime()} is set.
 *   <li>the {@code last committed offset + 1} for the {@link Consumer#position(TopicPartition)
 *       topic partition}.
 * </ul>
 *
 * <h4>Splitting</h4>
 *
 * <p>Consumer group members must not consume from the same {@link TopicPartition} simultaneously
 * when {@code enable.auto.commit} is set. Doing so may arbitrarily overwrite a consumer group's
 * committed offset for a {@link TopicPartition}. Restriction trackers for a {@link
 * KafkaSourceDescriptor} are wrapped as {@link UnsplittableRestrictionTracker<OffsetRange, Long>}
 * and will only return a non-null {@link org.apache.beam.sdk.transforms.splittabledofn.SplitResult}
 * for a checkpoint. To the extent possible in the SDK, this reduces the risk of overwriting
 * committed offsets when {@code enable.auto.commit} is set and prevents concurrent use of
 * per-{@link TopicPartition} cached {@link Consumer} resources.
 *
 * <p>TODO(https://github.com/apache/beam/issues/20280): Add support for initial splitting.
 *
 * <h4>Checkpoint and Resume Processing</h4>
 *
 * <p>There are 2 types of checkpoint here: self-checkpoint which invokes by the DoFn and
 * system-checkpoint which is issued by the runner via {@link
 * org.apache.beam.model.fnexecution.v1.BeamFnApi.ProcessBundleSplitRequest}. Every time the
 * consumer gets empty response from {@link Consumer#poll(long)}, {@link ReadFromKafkaDoFn} will
 * checkpoint the current {@link KafkaSourceDescriptor} and move to process the next element. These
 * deferred elements will be resumed by the runner as soon as possible.
 *
 * <h4>Progress and Size</h4>
 *
 * <p>The progress is provided by {@link GrowableOffsetRangeTracker} or per {@link
 * KafkaSourceDescriptor}. For an infinite {@link OffsetRange}, a Kafka {@link Consumer} is used in
 * the {@link GrowableOffsetRangeTracker} as the {@link
 * GrowableOffsetRangeTracker.RangeEndEstimator} to poll the latest offset. Please refer to {@link
 * ReadFromKafkaDoFn#restrictionTracker(KafkaSourceDescriptor, OffsetRange)} for details.
 *
 * <p>The size is computed by {@link ReadFromKafkaDoFn#getSize(KafkaSourceDescriptor, OffsetRange)}.
 * A {@link KafkaIOUtils.MovingAvg} is used to track the average size of kafka records.
 *
 * <h4>Track Watermark</h4>
 *
 * <p>The {@link WatermarkEstimator} is created by {@link
 * ReadSourceDescriptors#getCreateWatermarkEstimatorFn()}. The estimated watermark is computed by
 * this {@link WatermarkEstimator} based on output timestamps computed by {@link
 * ReadSourceDescriptors#getExtractOutputTimestampFn()} (SerializableFunction)}. The default
 * configuration is using {@link ReadSourceDescriptors#withProcessingTime()} as the {@code
 * extractTimestampFn} and {@link
 * ReadSourceDescriptors#withMonotonicallyIncreasingWatermarkEstimator()} as the {@link
 * WatermarkEstimator}.
 *
 * <h4>Stop Reading from Removed {@link TopicPartition}</h4>
 *
 * {@link ReadFromKafkaDoFn} will stop reading from any removed {@link TopicPartition} automatically
 * by querying Kafka {@link Consumer} APIs. Please note that stopping reading may not happen as soon
 * as the {@link TopicPartition} is removed. For example, the removal could happen at the same time
 * when {@link ReadFromKafkaDoFn} performs a {@link Consumer#poll(Duration)}. In that case, the
 * {@link ReadFromKafkaDoFn} will still output the fetched records.
 *
 * <h4>Stop Reading from Stopped {@link TopicPartition}</h4>
 *
 * {@link ReadFromKafkaDoFn} will also stop reading from certain {@link TopicPartition} if it's a
 * good time to do so by querying {@link ReadFromKafkaDoFn#checkStopReadingFn}. {@link
 * ReadFromKafkaDoFn#checkStopReadingFn} is a customer-provided callback which is used to determine
 * whether to stop reading from the given {@link TopicPartition}. Similar to the mechanism of
 * stopping reading from removed {@link TopicPartition}, the stopping reading may not happens
 * immediately.
 */
abstract class ReadFromKafkaDoFn<K, V>
    extends DoFn<KafkaSourceDescriptor, KV<KafkaSourceDescriptor, KafkaRecord<K, V>>> {

  static <K, V> ReadFromKafkaDoFn<K, V> create(
      ReadSourceDescriptors<K, V> transform,
      TupleTag<KV<KafkaSourceDescriptor, KafkaRecord<K, V>>> recordTag) {
    if (transform.isBounded()) {
      return new Bounded<>(transform, recordTag);
    } else {
      return new Unbounded<>(transform, recordTag);
    }
  }

  @UnboundedPerElement
  private static class Unbounded<K, V> extends ReadFromKafkaDoFn<K, V> {
    Unbounded(
        ReadSourceDescriptors<K, V> transform,
        TupleTag<KV<KafkaSourceDescriptor, KafkaRecord<K, V>>> recordTag) {
      super(transform, recordTag);
    }
  }

  @BoundedPerElement
  private static class Bounded<K, V> extends ReadFromKafkaDoFn<K, V> {
    Bounded(
        ReadSourceDescriptors<K, V> transform,
        TupleTag<KV<KafkaSourceDescriptor, KafkaRecord<K, V>>> recordTag) {
      super(transform, recordTag);
    }
  }

  private ReadFromKafkaDoFn(
      ReadSourceDescriptors<K, V> transform,
      TupleTag<KV<KafkaSourceDescriptor, KafkaRecord<K, V>>> recordTag) {
    final SerializableFunction<Map<String, Object>, Consumer<byte[], byte[]>> consumerFactoryFn =
        transform.getConsumerFactoryFn();
    this.consumerConfig = transform.getConsumerConfig();
    this.keyDeserializerProvider =
        Preconditions.checkArgumentNotNull(transform.getKeyDeserializerProvider());
    this.valueDeserializerProvider =
        Preconditions.checkArgumentNotNull(transform.getValueDeserializerProvider());
    this.extractOutputTimestampFn = transform.getExtractOutputTimestampFn();
    this.createWatermarkEstimatorFn = transform.getCreateWatermarkEstimatorFn();
    this.timestampPolicyFactory = transform.getTimestampPolicyFactory();
    this.checkStopReadingFn = transform.getCheckStopReadingFn();
    this.badRecordRouter = transform.getBadRecordRouter();
    this.recordTag = recordTag;
    this.statsCacheSupplier =
        new MemoizingPerInstantiationSerializableSupplier<>(
            () ->
                CacheBuilder.newBuilder()
                    .concurrencyLevel(Runtime.getRuntime().availableProcessors())
                    .expireAfterAccess(Duration.ofMinutes(1))
                    .build(
                        new CacheLoader<KafkaSourceDescriptor, PartitionStats>() {
                          @Override
                          public PartitionStats load(KafkaSourceDescriptor sourceDescriptor) {
                            return new PartitionStats();
                          }
                        }));
    this.contextCacheSupplier =
        new MemoizingPerInstantiationSerializableSupplier<>(
            () ->
                CacheBuilder.newBuilder()
                    .concurrencyLevel(Runtime.getRuntime().availableProcessors())
                    .expireAfterAccess(Duration.ofMinutes(1))
                    .<KafkaSourceDescriptor, AtomicReference<@Nullable PartitionContext>>
                        removalListener(
                            notification -> {
                              final @Nullable AtomicReference<@Nullable PartitionContext> slot =
                                  notification.getValue();
                              if (slot != null) {
                                final @Nullable PartitionContext value = slot.getAndSet(null);
                                if (value != null) {
                                  value.consumer.close();
                                }
                              }
                            })
                    .build(
                        new CacheLoader<
                            KafkaSourceDescriptor, AtomicReference<@Nullable PartitionContext>>() {
                          @Override
                          public AtomicReference<@Nullable PartitionContext> load(
                              KafkaSourceDescriptor sourceDescriptor) {
                            LOG.info(
                                "Creating Kafka consumer for restriction processing for {}",
                                sourceDescriptor);
                            final Map<String, Object> config =
                                KafkaIOUtils.overrideBootstrapServersConfig(
                                    consumerConfig, sourceDescriptor);
                            final Consumer<byte[], byte[]> consumer =
                                consumerFactoryFn.apply(config);
                            consumer.assign(
                                Collections.singleton(sourceDescriptor.getTopicPartition()));
                            return new AtomicReference<>(new PartitionContext(consumer));
                          }
                        }));
    this.consumerPollingTimeout =
        Duration.ofSeconds(
            transform.getConsumerPollingTimeout() > 0
                ? transform.getConsumerPollingTimeout()
                : DEFAULT_KAFKA_POLL_TIMEOUT);
  }

  private static final Logger LOG = LoggerFactory.getLogger(ReadFromKafkaDoFn.class);

  private static final Joiner COMMA_JOINER = Joiner.on(',');

  private final @Nullable CheckStopReadingFn checkStopReadingFn;

  private final @Nullable SerializableFunction<KafkaRecord<K, V>, Instant> extractOutputTimestampFn;
  private final @Nullable SerializableFunction<Instant, WatermarkEstimator<Instant>>
      createWatermarkEstimatorFn;
  private final @Nullable TimestampPolicyFactory<K, V> timestampPolicyFactory;

  private final BadRecordRouter badRecordRouter;

  private final TupleTag<KV<KafkaSourceDescriptor, KafkaRecord<K, V>>> recordTag;

  private static final class PartitionStats {
    final MovingAvg avgRecordSize = new MovingAvg(1.0);
    final AtomicLong latestOffsetEstimator = new AtomicLong(Long.MIN_VALUE);
  }

  private static final PeekingIterator<ConsumerRecord<byte[], byte[]>> EMPTY_PEEKING_ITERATOR =
      Iterators.peekingIterator(Collections.emptyIterator());

  private static final class PartitionContext {
    final Consumer<byte[], byte[]> consumer;
    PeekingIterator<ConsumerRecord<byte[], byte[]>> pendingRecords = EMPTY_PEEKING_ITERATOR;

    PartitionContext(Consumer<byte[], byte[]> consumer) {
      this.consumer = consumer;
    }
  }

  private final SerializableSupplier<LoadingCache<KafkaSourceDescriptor, PartitionStats>>
      statsCacheSupplier;

  private final SerializableSupplier<
          LoadingCache<KafkaSourceDescriptor, AtomicReference<@Nullable PartitionContext>>>
      contextCacheSupplier;

  private transient @MonotonicNonNull LoadingCache<KafkaSourceDescriptor, PartitionStats>
      statsCache;

  private transient @MonotonicNonNull LoadingCache<
          KafkaSourceDescriptor, AtomicReference<@Nullable PartitionContext>>
      contextCache;

  // Initialized in setup() and closed in teardown().
  private transient @Nullable Deserializer<K> keyDeserializerInstance = null;
  private transient @Nullable Deserializer<V> valueDeserializerInstance = null;
  private static final long DEFAULT_KAFKA_POLL_TIMEOUT = 2L;
  @VisibleForTesting final Duration consumerPollingTimeout;
  @VisibleForTesting final DeserializerProvider<K> keyDeserializerProvider;
  @VisibleForTesting final DeserializerProvider<V> valueDeserializerProvider;
  @VisibleForTesting final Map<String, Object> consumerConfig;
  @VisibleForTesting static final String METRIC_NAMESPACE = KafkaUnboundedReader.METRIC_NAMESPACE;

  @VisibleForTesting
  static final String RAW_SIZE_METRIC_PREFIX = KafkaUnboundedReader.RAW_SIZE_METRIC_PREFIX;

  @RequiresNonNull({"contextCache"})
  private PartitionContext checkoutContext(KafkaSourceDescriptor sourceDescriptor) {
    PartitionContext partitionContext;
    while ((partitionContext = this.contextCache.getUnchecked(sourceDescriptor).getAndSet(null))
        == null) {
      this.contextCache.invalidate(sourceDescriptor);
    }
    return partitionContext;
  }

  @GetInitialRestriction
  @RequiresNonNull({"contextCache"})
  public OffsetRange initialRestriction(@Element KafkaSourceDescriptor kafkaSourceDescriptor) {
    final PartitionContext partitionContext = checkoutContext(kafkaSourceDescriptor);
    final long startOffset;
    final long stopOffset;
    try {
      final Consumer<byte[], byte[]> consumer = partitionContext.consumer;

      final @Nullable Long startReadOffset = kafkaSourceDescriptor.getStartReadOffset();
      final @Nullable Instant startReadTime = kafkaSourceDescriptor.getStartReadTime();
      if (startReadOffset != null) {
        startOffset = startReadOffset;
      } else if (startReadTime != null) {
        startOffset =
            Preconditions.checkStateNotNull(
                    consumer
                        .offsetsForTimes(
                            Collections.singletonMap(
                                kafkaSourceDescriptor.getTopicPartition(),
                                startReadTime.getMillis()))
                        .get(kafkaSourceDescriptor.getTopicPartition()))
                .offset();
      } else {
        startOffset = consumer.position(kafkaSourceDescriptor.getTopicPartition());
      }

      final @Nullable Long stopReadOffset = kafkaSourceDescriptor.getStopReadOffset();
      final @Nullable Instant stopReadTime = kafkaSourceDescriptor.getStopReadTime();
      if (stopReadOffset != null) {
        stopOffset = stopReadOffset;
      } else if (stopReadTime != null) {
        stopOffset =
            Preconditions.checkStateNotNull(
                    consumer
                        .offsetsForTimes(
                            Collections.singletonMap(
                                kafkaSourceDescriptor.getTopicPartition(),
                                stopReadTime.getMillis()))
                        .get(kafkaSourceDescriptor.getTopicPartition()))
                .offset();
      } else {
        stopOffset = Long.MAX_VALUE;
      }
    } finally {
      this.contextCache.put(kafkaSourceDescriptor, new AtomicReference<>(partitionContext));
    }

    final OffsetRange initialRestriction = new OffsetRange(startOffset, stopOffset);
    Lineage.getSources()
        .add(
            "kafka",
            ImmutableList.of(
                Optional.ofNullable(
                        KafkaIOUtils.overrideBootstrapServersConfig(
                                consumerConfig, kafkaSourceDescriptor)
                            .get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG))
                    .map(
                        value ->
                            (@Nullable List<String>)
                                ConfigDef.parseType(
                                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                                    value,
                                    ConfigDef.Type.LIST))
                    .map(ImmutableSet::copyOf)
                    .map(COMMA_JOINER::join)
                    .get(),
                MoreObjects.firstNonNull(
                    kafkaSourceDescriptor.getTopic(),
                    kafkaSourceDescriptor.getTopicPartition().topic())));
    return initialRestriction;
  }

  @GetInitialWatermarkEstimatorState
  public Instant getInitialWatermarkEstimatorState(@Timestamp Instant currentElementTimestamp) {
    return currentElementTimestamp;
  }

  @NewWatermarkEstimator
  public WatermarkEstimator<Instant> newWatermarkEstimator(
      @WatermarkEstimatorState Instant watermarkEstimatorState) {
    SerializableFunction<Instant, WatermarkEstimator<Instant>> createWatermarkEstimatorFn =
        Preconditions.checkStateNotNull(this.createWatermarkEstimatorFn);
    return createWatermarkEstimatorFn.apply(ensureTimestampWithinBounds(watermarkEstimatorState));
  }

  @GetSize
  @RequiresNonNull({"statsCache"})
  public double getSize(
      @Element KafkaSourceDescriptor kafkaSourceDescriptor, @Restriction OffsetRange offsetRange) {
    final @Nullable PartitionStats stats = this.statsCache.getIfPresent(kafkaSourceDescriptor);
    // The tracker estimates the offset range by subtracting the last claimed position from the
    // currently observed end offset for the partition belonging to this split.
    final double estimatedOffsetRange =
        restrictionTracker(kafkaSourceDescriptor, offsetRange).getProgress().getWorkRemaining();

    // Before processing elements, we don't have a good estimated size of records.
    // When processing elements, a moving average estimates the size of records.
    // Return the estimated offset range scaled by the estimated size if present.
    return stats == null ? estimatedOffsetRange : estimatedOffsetRange * stats.avgRecordSize.get();
  }

  @NewTracker
  @RequiresNonNull({"statsCache"})
  public UnsplittableRestrictionTracker<OffsetRange, Long> restrictionTracker(
      @Element KafkaSourceDescriptor kafkaSourceDescriptor, @Restriction OffsetRange restriction) {
    if (restriction.getTo() < Long.MAX_VALUE) {
      return new UnsplittableRestrictionTracker<>(new OffsetRangeTracker(restriction));
    }

    // Offset estimators are cached per topic-partition so that the latest known end offset updated
    // by processElement() can be reused across restrictionTracker() and getSize() calls.
    final AtomicLong latestOffsetEstimator =
        this.statsCache.getUnchecked(kafkaSourceDescriptor).latestOffsetEstimator;
    return new UnsplittableRestrictionTracker<>(
        new GrowableOffsetRangeTracker(restriction.getFrom(), latestOffsetEstimator::get));
  }

  @ProcessElement
  @RequiresNonNull({"statsCache", "contextCache"})
  public ProcessContinuation processElement(
      @Element KafkaSourceDescriptor kafkaSourceDescriptor,
      RestrictionTracker<OffsetRange, Long> tracker,
      WatermarkEstimator<Instant> watermarkEstimator,
      MultiOutputReceiver receiver)
      throws Exception {
    final PartitionStats stats = this.statsCache.get(kafkaSourceDescriptor);
    final MovingAvg avgRecordSize = stats.avgRecordSize;
    final AtomicLong latestOffsetEstimator = stats.latestOffsetEstimator;
    final Deserializer<K> keyDeserializerInstance =
        Preconditions.checkStateNotNull(this.keyDeserializerInstance);
    final Deserializer<V> valueDeserializerInstance =
        Preconditions.checkStateNotNull(this.valueDeserializerInstance);
    final TopicPartition topicPartition = kafkaSourceDescriptor.getTopicPartition();

    // TODO: Metrics should be reported per split instead of partition, add bootstrap server hash?
    final Distribution rawSizes =
        Metrics.distribution(METRIC_NAMESPACE, RAW_SIZE_METRIC_PREFIX + topicPartition.toString());
    final Gauge backlogBytes =
        Metrics.gauge(
            METRIC_NAMESPACE, RAW_SIZE_METRIC_PREFIX + "backlogBytes_" + topicPartition.toString());

    final PartitionContext partitionContext = checkoutContext(kafkaSourceDescriptor);
    final Consumer<byte[], byte[]> consumer = partitionContext.consumer;
    final KafkaMetrics kafkaMetrics = KafkaSinkMetrics.kafkaMetrics();
    try {
      // Stop processing current TopicPartition when it's time to stop.
      if (checkStopReadingFn != null && checkStopReadingFn.apply(topicPartition)) {
        partitionContext.pendingRecords = EMPTY_PEEKING_ITERATOR;
        consumer.pause(Collections.singleton(topicPartition));
        // Attempt to claim the last element in the restriction, such that the restriction tracker
        // doesn't throw an exception when checkDone is called
        tracker.tryClaim(tracker.currentRestriction().getTo() - 1);
        return ProcessContinuation.stop();
      }
      // If there is a timestampPolicyFactory, create the TimestampPolicy for current
      // TopicPartition.
      TimestampPolicy<K, V> timestampPolicy = null;
      if (timestampPolicyFactory != null) {
        timestampPolicy =
            timestampPolicyFactory.createTimestampPolicy(
                topicPartition, Optional.ofNullable(watermarkEstimator.currentWatermark()));
      }

      Duration remainingTimeout = this.consumerPollingTimeout;
      long expectedOffset = tracker.currentRestriction().getFrom();
      consumer.resume(Collections.singleton(topicPartition));
      if (!partitionContext.pendingRecords.hasNext()
          || partitionContext.pendingRecords.peek().offset() != expectedOffset) {
        partitionContext.pendingRecords = EMPTY_PEEKING_ITERATOR;
        long currentPosition = -1L;
        try {
          currentPosition = consumer.position(topicPartition);
        } catch (KafkaException e) {
          // Position is undefined or unavailable; fall through to seek.
        }
        if (currentPosition != expectedOffset) {
          consumer.seek(topicPartition, expectedOffset);
        }
      }
      final Stopwatch pollTimer = Stopwatch.createUnstarted();

      while (Duration.ZERO.compareTo(remainingTimeout) < 0) {
        if (!partitionContext.pendingRecords.hasNext()) {
          // TODO: Remove this timer and use the existing fetch-latency-avg metric.
          // A consumer will often have prefetches waiting to be returned immediately in which case
          // this timer may contribute more latency than it measures.
          // See https://shipilev.net/blog/2014/nanotrusting-nanotime/ for more information.
          pollTimer.reset().start();
          // Fetch the next records.
          final ConsumerRecords<byte[], byte[]> rawRecords = consumer.poll(remainingTimeout);
          final Duration elapsed = pollTimer.elapsed();
          try {
            final long position = consumer.position(topicPartition);
            consumer
                .currentLag(topicPartition)
                .ifPresent(lag -> latestOffsetEstimator.lazySet(position + lag));
          } catch (InvalidOffsetException e) {
            // The position is undefined or out of range.
            latestOffsetEstimator.lazySet(Long.MIN_VALUE);
          } catch (KafkaException e) {
            // Wakeups, interrupts, authentication failures, authorization failures, timeouts and
            // unrecoverable errors can be ignored. This routine is reattempted on every iteration
            // and fallback methods would likely trigger the same unrecoverable errors.
          }

          try {
            remainingTimeout = remainingTimeout.minus(elapsed);
          } catch (ArithmeticException e) {
            remainingTimeout = Duration.ZERO;
          }
          kafkaMetrics.updateSuccessfulRpcMetrics(topicPartition.topic(), elapsed);

          // No progress when the polling timeout expired.
          // Self-checkpoint and move to process the next element.
          if (rawRecords == ConsumerRecords.<byte[], byte[]>empty()) {
            if (!topicPartitionExists(
                kafkaSourceDescriptor.getTopicPartition(),
                consumer.partitionsFor(kafkaSourceDescriptor.getTopic()))) {
              consumer.pause(Collections.singleton(topicPartition));
              return ProcessContinuation.stop();
            }
            if (timestampPolicy != null) {
              updateWatermarkManually(timestampPolicy, watermarkEstimator, tracker);
            }
            return ProcessContinuation.resume();
          }
          partitionContext.pendingRecords = Iterators.peekingIterator(rawRecords.iterator());
        }

        // Visible progress within the consumer polling timeout.
        // Partially or fully claim and process records in this batch.
        long rawSizesSum = 0L;
        long rawSizesCount = 0L;
        long rawSizesMin = Long.MAX_VALUE;
        long rawSizesMax = Long.MIN_VALUE;
        final PeekingIterator<ConsumerRecord<byte[], byte[]>> pendingRecords =
            partitionContext.pendingRecords;
        try {
          while (pendingRecords.hasNext()) {
            ConsumerRecord<byte[], byte[]> rawRecord = pendingRecords.peek();
            if (!tracker.tryClaim(rawRecord.offset())) {
              return ProcessContinuation.stop();
            }
            pendingRecords.next();
            expectedOffset = rawRecord.offset() + 1;
            try {
              KafkaRecord<K, V> kafkaRecord =
                  new KafkaRecord<>(
                      rawRecord.topic(),
                      rawRecord.partition(),
                      rawRecord.offset(),
                      rawRecord.timestamp(),
                      KafkaTimestampType.forOrdinal(rawRecord.timestampType().ordinal()),
                      rawRecord.headers(),
                      keyDeserializerInstance.deserialize(
                          rawRecord.topic(), rawRecord.headers(), rawRecord.key()),
                      valueDeserializerInstance.deserialize(
                          rawRecord.topic(), rawRecord.headers(), rawRecord.value()));
              int recordSize =
                  (rawRecord.key() == null ? 0 : rawRecord.key().length)
                      + (rawRecord.value() == null ? 0 : rawRecord.value().length);
              rawSizesSum = rawSizesSum + recordSize;
              rawSizesCount = rawSizesCount + 1L;
              rawSizesMin = Math.min(rawSizesMin, recordSize);
              rawSizesMax = Math.max(rawSizesMax, recordSize);
              Instant outputTimestamp;
              // The outputTimestamp and watermark will be computed by timestampPolicy, where the
              // WatermarkEstimator should be a manual one.
              if (timestampPolicy != null) {
                TimestampPolicyContext context =
                    updateWatermarkManually(timestampPolicy, watermarkEstimator, tracker);
                outputTimestamp = timestampPolicy.getTimestampForRecord(context, kafkaRecord);
              } else {
                Preconditions.checkStateNotNull(this.extractOutputTimestampFn);
                outputTimestamp = extractOutputTimestampFn.apply(kafkaRecord);
              }
              receiver
                  .get(recordTag)
                  .outputWithTimestamp(KV.of(kafkaSourceDescriptor, kafkaRecord), outputTimestamp);
            } catch (SerializationException e) {
              // This exception should only occur during the key and value deserialization when
              // creating the Kafka Record
              badRecordRouter.route(
                  receiver,
                  rawRecord,
                  null,
                  e,
                  "Failure deserializing Key or Value of Kakfa record reading from Kafka");
              if (timestampPolicy != null) {
                updateWatermarkManually(timestampPolicy, watermarkEstimator, tracker);
              }
            }
          }
          partitionContext.pendingRecords = EMPTY_PEEKING_ITERATOR;
        } finally {
          if (rawSizesCount > 0L) {
            avgRecordSize.update((double) rawSizesSum, rawSizesCount);
            rawSizes.update(rawSizesSum, rawSizesCount, rawSizesMin, rawSizesMax);
          }
        }

        // Non-visible progress within the consumer polling timeout.
        // Claim up to the current position.
        if (expectedOffset < (expectedOffset = consumer.position(topicPartition))) {
          if (!tracker.tryClaim(expectedOffset - 1)) {
            return ProcessContinuation.stop();
          }
          if (timestampPolicy != null) {
            updateWatermarkManually(timestampPolicy, watermarkEstimator, tracker);
          }
        }

        final long estimatedBacklogBytes =
            (long)
                (UnsignedLong.fromLongBits(
                            Math.max(expectedOffset, latestOffsetEstimator.get()) - expectedOffset)
                        .doubleValue()
                    * avgRecordSize.get());
        backlogBytes.set(estimatedBacklogBytes);
        kafkaMetrics.updateBacklogBytes(
            kafkaSourceDescriptor.getTopic(),
            kafkaSourceDescriptor.getPartition(),
            estimatedBacklogBytes);
      }

      if (timestampPolicy != null) {
        updateWatermarkManually(timestampPolicy, watermarkEstimator, tracker);
      }

      return ProcessContinuation.resume();
    } finally {
      this.contextCache.put(kafkaSourceDescriptor, new AtomicReference<>(partitionContext));
      kafkaMetrics.flushBufferedMetrics();
    }
  }

  private boolean topicPartitionExists(
      TopicPartition topicPartition, List<PartitionInfo> partitionInfos) {
    // Check if the current TopicPartition still exists.
    return partitionInfos.stream()
        .anyMatch(partitionInfo -> partitionInfo.partition() == topicPartition.partition());
  }

  private TimestampPolicyContext updateWatermarkManually(
      TimestampPolicy<K, V> timestampPolicy,
      WatermarkEstimator<Instant> watermarkEstimator,
      RestrictionTracker<OffsetRange, Long> tracker) {
    checkState(watermarkEstimator instanceof ManualWatermarkEstimator);
    TimestampPolicyContext context =
        new TimestampPolicyContext(
            (long) ((HasProgress) tracker).getProgress().getWorkRemaining(), Instant.now());
    ((ManualWatermarkEstimator<Instant>) watermarkEstimator)
        .setWatermark(ensureTimestampWithinBounds(timestampPolicy.getWatermark(context)));
    return context;
  }

  @GetRestrictionCoder
  public Coder<OffsetRange> restrictionCoder() {
    return new OffsetRange.Coder();
  }

  @Setup
  @EnsuresNonNull({"statsCache", "contextCache"})
  public void setup() throws Exception {
    statsCache = statsCacheSupplier.get();
    contextCache = contextCacheSupplier.get();

    keyDeserializerInstance = keyDeserializerProvider.getDeserializer(consumerConfig, true);
    valueDeserializerInstance = valueDeserializerProvider.getDeserializer(consumerConfig, false);
    if (checkStopReadingFn != null) {
      checkStopReadingFn.setup();
    }
  }

  @Teardown
  @RequiresNonNull({"statsCache", "contextCache"})
  public void teardown() throws Exception {
    final LoadingCache<KafkaSourceDescriptor, PartitionStats> statsCache = this.statsCache;
    final LoadingCache<KafkaSourceDescriptor, AtomicReference<@Nullable PartitionContext>>
        contextCache = this.contextCache;

    try {
      if (valueDeserializerInstance != null) {
        Closeables.close(valueDeserializerInstance, true);
        valueDeserializerInstance = null;
      }
      if (keyDeserializerInstance != null) {
        Closeables.close(keyDeserializerInstance, true);
        keyDeserializerInstance = null;
      }
    } catch (Exception anyException) {
      LOG.warn("Failed to close resource during teardown.", anyException);
    }
    if (checkStopReadingFn != null) {
      checkStopReadingFn.teardown();
    }

    // Allow the caches to perform clean up tasks when this instance is about to be deleted.
    statsCache.cleanUp();
    contextCache.cleanUp();
  }

  private static Instant ensureTimestampWithinBounds(Instant timestamp) {
    if (timestamp.isBefore(BoundedWindow.TIMESTAMP_MIN_VALUE)) {
      timestamp = BoundedWindow.TIMESTAMP_MIN_VALUE;
    } else if (timestamp.isAfter(BoundedWindow.TIMESTAMP_MAX_VALUE)) {
      timestamp = BoundedWindow.TIMESTAMP_MAX_VALUE;
    }
    return timestamp;
  }
}
