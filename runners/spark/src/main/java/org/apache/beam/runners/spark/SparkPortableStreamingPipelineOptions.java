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
package org.apache.beam.runners.spark;

import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PortablePipelineOptions;

/** Pipeline options specific to the Spark portable runner running a streaming job. */
public interface SparkPortableStreamingPipelineOptions
    extends SparkPipelineOptions, PortablePipelineOptions {
  @Description(
      "Timeout for Spark portable streaming, in milliseconds."
          + "Default (-1L) is infinity, i.e. no timeout.")
  @Default.Long(-1L)
  Long getStreamingTimeoutMs();

  void setStreamingTimeoutMs(Long value);

  @Description(
      "Maximum time in milliseconds for SingleEmitInputDStream to wait for the initial emitted "
          + "batch's watermark to advance before generating the next batch. Values <= 0 fall back "
          + "to the default of 60000ms (60s).")
  @Default.Long(60_000L)
  Long getWatermarkSyncTimeoutMs();

  void setWatermarkSyncTimeoutMs(Long value);
}
