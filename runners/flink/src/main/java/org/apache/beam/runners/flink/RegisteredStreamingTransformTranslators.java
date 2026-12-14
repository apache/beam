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
package org.apache.beam.runners.flink;

import java.util.Map;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.util.common.ReflectHelpers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Loads and registers {@link FlinkStreamingTransformTranslatorRegistrar} implementations. */
@SuppressWarnings("rawtypes")
final class RegisteredStreamingTransformTranslators {
  private static final Logger LOG =
      LoggerFactory.getLogger(RegisteredStreamingTransformTranslators.class);

  private RegisteredStreamingTransformTranslators() {}

  static void registerAll(
      Map<String, FlinkStreamingPipelineTranslator.StreamTransformTranslator> table) {
    register(
        table,
        ReflectHelpers.loadServicesOrdered(FlinkStreamingTransformTranslatorRegistrar.class));
  }

  static void register(
      Map<String, FlinkStreamingPipelineTranslator.StreamTransformTranslator> table,
      Iterable<FlinkStreamingTransformTranslatorRegistrar> registrars) {
    for (FlinkStreamingTransformTranslatorRegistrar registrar : registrars) {
      for (Map.Entry<String, FlinkStreamingTransformTranslator<?>> entry :
          registrar.getTransformTranslators().entrySet()) {
        String urn = entry.getKey();
        if (table.containsKey(urn)) {
          throw new IllegalStateException(
              String.format(
                  "%s registers a Flink streaming translator for %s, which already has one",
                  registrar.getClass().getName(), urn));
        }
        table.put(urn, new Adapter<>(entry.getValue()));
        LOG.info(
            "Registered Flink streaming translator {} for {} from {}",
            entry.getValue().getClass().getName(),
            urn,
            registrar.getClass().getName());
      }
    }
  }

  private static final class Adapter<T extends PTransform<?, ?>>
      extends FlinkStreamingPipelineTranslator.StreamTransformTranslator<T> {
    private final FlinkStreamingTransformTranslator<T> delegate;

    private Adapter(FlinkStreamingTransformTranslator<T> delegate) {
      this.delegate = delegate;
    }

    @Override
    void translateNode(T transform, FlinkStreamingTranslationContext context) {
      delegate.translate(transform, context);
    }

    @Override
    boolean canTranslate(T transform, FlinkStreamingTranslationContext context) {
      return delegate.canTranslate(transform, context);
    }
  }
}
