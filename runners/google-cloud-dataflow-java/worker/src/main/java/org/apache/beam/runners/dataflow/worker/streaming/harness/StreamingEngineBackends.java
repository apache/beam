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

import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableMap;
import org.apache.beam.runners.dataflow.worker.windmill.WindmillEndpoints.Endpoint;

/**
 * Represents the current state of connections to the Streaming Engine backend. Backends are updated
 * when backend workers assigned to the key ranges being processed by this user worker change during
 * pipeline execution. For example, changes can happen via autoscaling, load-balancing, or other
 * backend updates.
 */
@AutoValue
abstract class StreamingEngineBackends {
  static final StreamingEngineBackends EMPTY = builder().build();

  static Builder builder() {
    return new AutoValue_StreamingEngineBackends.Builder()
        .setWindmillStreams(ImmutableMap.of())
        .setGlobalDataStreams(ImmutableMap.of())
        .setIsDispatcherFallback(false);
  }

  abstract ImmutableMap<Endpoint, WindmillStreamSender> windmillStreams();

  /** Mapping of GlobalDataIds and the direct GetDataStreams used fetch them. */
  abstract ImmutableMap<String, GlobalDataStreamSender> globalDataStreams();

  /**
   * True when the active work endpoints route through the dispatcher fallback (no backend worker
   * token) rather than directly to Windmill backends.
   */
  abstract boolean isDispatcherFallback();

  @AutoValue.Builder
  abstract static class Builder {
    public abstract Builder setWindmillStreams(ImmutableMap<Endpoint, WindmillStreamSender> value);

    public abstract Builder setGlobalDataStreams(
        ImmutableMap<String, GlobalDataStreamSender> value);

    public abstract Builder setIsDispatcherFallback(boolean value);

    public abstract StreamingEngineBackends build();
  }
}
