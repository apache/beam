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
package org.apache.beam.runners.kafka.streams.translation;

import static org.apache.beam.runners.fnexecution.translation.PipelineTranslatorUtils.instantiateCoder;

import com.google.common.collect.ImmutableSet;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.model.pipeline.v1.RunnerApi;
import org.apache.beam.sdk.util.construction.PTransformTranslation;
import org.apache.beam.sdk.util.construction.ParDoTranslation;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.state.Stores;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;

/**
 * Translates the {@code beam:runner:executable_stage:v1} URN.
 *
 * <p>Adds an {@link ExecutableStageProcessor} node to the topology, wired to the processor that
 * produces the stage's input PCollection (resolved through {@link
 * KafkaStreamsTranslationContext#getProcessorNameForPCollection}). The processor runs the fused
 * user code in the SDK harness; its single output PCollection is registered so downstream
 * translators can attach to this node.
 *
 * <p>A stage with user state gets its input shuffled by key and a store for the state. Side inputs,
 * timers, and state other than value, bag and combining state are not supported yet and are
 * rejected, so the limitation fails fast.
 */
class ExecutableStageTranslator implements PTransformTranslator {

  static final String USER_STATE_STORE_SUFFIX = "-user-state";

  @Override
  public void translate(
      String transformId, RunnerApi.Pipeline pipeline, KafkaStreamsTranslationContext context) {
    RunnerApi.PTransform transform = pipeline.getComponents().getTransformsOrThrow(transformId);

    RunnerApi.ExecutableStagePayload stagePayload;
    try {
      stagePayload = RunnerApi.ExecutableStagePayload.parseFrom(transform.getSpec().getPayload());
    } catch (IOException e) {
      throw new IllegalArgumentException(
          "Failed to parse ExecutableStagePayload for transform " + transformId, e);
    }

    // Fail fast on stage features that are not yet supported, so users get a clear message rather
    // than a silent miss further down the harness/topology path.
    if (stagePayload.getSideInputsCount() > 0) {
      throw new UnsupportedOperationException(
          "ExecutableStage "
              + transformId
              + " has side inputs; side inputs are not yet supported by the Kafka Streams runner.");
    }
    if (stagePayload.getTimersCount() > 0) {
      throw new UnsupportedOperationException(
          "ExecutableStage "
              + transformId
              + " uses timers; timers are not yet supported by the Kafka Streams runner.");
    }
    // The payload distinguishes the main input from side inputs, so reading it from the payload
    // is unambiguous even before we add side-input support.
    String inputPCollectionId = stagePayload.getInput();
    RunnerApi.WindowingStrategy windowingStrategy =
        pipeline
            .getComponents()
            .getWindowingStrategiesOrThrow(
                pipeline
                    .getComponents()
                    .getPcollectionsOrThrow(inputPCollectionId)
                    .getWindowingStrategyId());
    checkParDosSupported(transformId, stagePayload);
    if (stagePayload.getUserStatesCount() > 0
        && windowingStrategy.getMergeStatus() == RunnerApi.MergeStatus.Enum.NEEDS_MERGE) {
      throw new UnsupportedOperationException(
          "ExecutableStage "
              + transformId
              + " uses state in merging windows that have not been merged by a GroupByKey, which is"
              + " not supported by the Kafka Streams runner.");
    }
    String parentProcessor = context.getProcessorNameForPCollection(inputPCollectionId);
    String inputNode;
    int partitionCount;
    @Nullable String userStateStoreName;
    if (stagePayload.getUserStatesCount() > 0) {
      // State is kept per key, so every element of a key has to reach the same task. The shuffle
      // and the store are named after the user's transform, as GroupByKey's are, because a stage's
      // own id can be too long for a topic name.
      String statefulTransformId = stagePayload.getUserStates(0).getTransformId();
      @SuppressWarnings("unchecked")
      WindowedValues.WindowedValueCoder<KV<Object, Object>> inputCoder =
          (WindowedValues.WindowedValueCoder<KV<Object, Object>>)
              (Object) instantiateCoder(inputPCollectionId, pipeline.getComponents());
      inputNode =
          GroupByKeyTranslator.addShuffle(
              statefulTransformId, inputPCollectionId, inputCoder, context);
      partitionCount = context.getPipelineOptions().getInternalParallelism();
      userStateStoreName =
          KafkaStreamsTranslationContext.getStoreName(statefulTransformId, USER_STATE_STORE_SUFFIX);
    } else {
      // A stateless stage runs wherever its input runs: same task, so same partition identity.
      inputNode = parentProcessor;
      partitionCount = context.getPartitionCount(inputPCollectionId);
      userStateStoreName = null;
    }
    Duration allowedLateness = Duration.millis(windowingStrategy.getAllowedLateness());

    // A multi-output stage (a DoFn with side outputs, or a Read whose SDF wrapper produces several
    // outputs) needs each output routed to the right downstream. Since downstream transforms are
    // wired to a producer node by PCollection id, and that node must exist when the stage is
    // translated, give each output its own relay node (StageOutputProcessor) and route to it by
    // name. A single-output stage needs none of this — it forwards to its one downstream directly
    // and registers itself as that output's producer. Outputs are sorted so the routing is
    // deterministic across topology builds.
    List<String> outputPCollectionIds = new ArrayList<>(transform.getOutputsMap().values());
    Collections.sort(outputPCollectionIds);
    boolean multiOutput = outputPCollectionIds.size() > 1;
    Map<String, String> outputChildByPCollectionId = new LinkedHashMap<>();
    if (multiOutput) {
      for (int i = 0; i < outputPCollectionIds.size(); i++) {
        outputChildByPCollectionId.put(outputPCollectionIds.get(i), transformId + "-output-" + i);
      }
    }

    Topology topology = context.getTopology();
    // The stage stamps its own transform id on the watermarks it emits, and aggregates its input
    // watermark from the reports of its single upstream transform (the producer of its input
    // PCollection, whose node name is the upstream transform id). Harness-reported metrics land in
    // this stage's container of the job's metrics step map.
    topology.addProcessor(
        transformId,
        () ->
            new ExecutableStageProcessor(
                stagePayload,
                context.getJobInfo(),
                transformId,
                ImmutableSet.of(parentProcessor),
                context.getMetricsContainerStepMap().getContainer(transformId),
                outputChildByPCollectionId,
                context.getPipelineOptions().getMaxBundleSize(),
                userStateStoreName,
                allowedLateness,
                context.getTerminationTracker()),
        inputNode);
    if (userStateStoreName != null) {
      addStore(topology, userStateStoreName, transformId);
      addStore(
          topology,
          userStateStoreName + ExecutableStageProcessor.USER_STATE_CLEANUP_SUFFIX,
          transformId);
    }

    if (multiOutput) {
      // One relay per output; downstream transforms wire to the relay, which re-stamps the stage's
      // watermark with the relay's own id so their watermark aggregation stays consistent.
      outputChildByPCollectionId.forEach(
          (outputPCollectionId, relayName) -> {
            topology.addProcessor(
                relayName,
                () -> new StageOutputProcessor(relayName, context.getTerminationTracker()),
                transformId);
            context.registerPCollectionProducer(outputPCollectionId, relayName);
            context.registerPCollectionPartitionCount(outputPCollectionId, partitionCount);
          });
    } else if (!outputPCollectionIds.isEmpty()) {
      context.registerPCollectionProducer(outputPCollectionIds.get(0), transformId);
      context.registerPCollectionPartitionCount(outputPCollectionIds.get(0), partitionCount);
    }
  }

  private static void addStore(Topology topology, String storeName, String processorName) {
    topology.addStateStore(
        Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(storeName), Serdes.ByteArray(), Serdes.ByteArray()),
        processorName);
  }

  /** Rejects the kinds of state, and the input ordering, that the runner cannot provide yet. */
  private static void checkParDosSupported(
      String transformId, RunnerApi.ExecutableStagePayload stagePayload) {
    for (String id : stagePayload.getTransformsList()) {
      RunnerApi.FunctionSpec spec = stagePayload.getComponents().getTransformsOrThrow(id).getSpec();
      if (!PTransformTranslation.PAR_DO_TRANSFORM_URN.equals(spec.getUrn())) {
        continue;
      }
      RunnerApi.ParDoPayload parDo;
      try {
        parDo = RunnerApi.ParDoPayload.parseFrom(spec.getPayload());
      } catch (IOException e) {
        throw new IllegalArgumentException("Failed to parse ParDoPayload for transform " + id, e);
      }
      if (parDo.getRequiresTimeSortedInput()) {
        throw new UnsupportedOperationException(
            "ExecutableStage "
                + transformId
                + " requires time-sorted input, which is not yet supported by the Kafka Streams"
                + " runner.");
      }
      parDo
          .getStateSpecsMap()
          .forEach(
              (name, state) -> {
                String protocol = state.getProtocol().getUrn();
                if (!ParDoTranslation.BAG_USER_STATE.equals(protocol)) {
                  throw new UnsupportedOperationException(
                      "ExecutableStage "
                          + transformId
                          + " uses state "
                          + name
                          + " of a kind ("
                          + protocol
                          + ") that is not yet supported by the Kafka Streams runner.");
                }
              });
    }
  }
}
