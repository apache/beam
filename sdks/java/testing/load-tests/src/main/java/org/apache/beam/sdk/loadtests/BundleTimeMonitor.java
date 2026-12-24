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
package org.apache.beam.sdk.loadtests;

import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;

/**
 * Bundle-level runtime monitor that records processing timestamps once per bundle rather than per
 * element, keeping measurement overhead negligible for high-throughput load tests while populating
 * the same {@code runtime} {@link Distribution} metric queried by {@link LoadTest}.
 */
class BundleTimeMonitor<T> extends DoFn<T, T> {

  private final Distribution timeDistribution;
  private transient boolean bundleHasElements;

  BundleTimeMonitor(String namespace, String name) {
    this.timeDistribution = Metrics.distribution(namespace, name);
  }

  @StartBundle
  public void startBundle() {
    bundleHasElements = false;
  }

  @ProcessElement
  public void processElement(@Element T element, OutputReceiver<T> out) {
    if (!bundleHasElements) {
      timeDistribution.update(System.currentTimeMillis());
      bundleHasElements = true;
    }
    out.output(element);
  }

  @FinishBundle
  public void finishBundle() {
    if (bundleHasElements) {
      timeDistribution.update(System.currentTimeMillis());
    }
  }
}
