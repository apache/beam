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

/**
 * Registers custom {@link FlinkStreamingTransformTranslator} instances with the classic Flink
 * streaming runner, keyed by transform URN. Discovered via {@link java.util.ServiceLoader}.
 *
 * <p>Registrars can only add new URNs; colliding with a built-in URN or another registrar fails
 * translation. This is an advanced extension point and may change between releases.
 */
public interface FlinkStreamingTransformTranslatorRegistrar {
  /** Translators to register, keyed by transform URN. */
  Map<String, FlinkStreamingTransformTranslator<?>> getTransformTranslators();
}
