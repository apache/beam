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
package org.apache.beam.runners.dataflow.worker;

import com.google.auto.value.AutoValue;
import java.util.concurrent.TimeUnit;

@AutoValue
public abstract class ActiveMessageMetadata {

  public abstract String userStepName();

  /** Start time from {@link System#nanoTime()} when processing of the active element began. */
  public abstract long startTimeNanos();

  /** Elapsed processing time in milliseconds since {@link #startTimeNanos()}. */
  public long elapsedMillis() {
    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTimeNanos());
  }

  static ActiveMessageMetadata create(String userStepName, long startTimeNanos) {
    return new AutoValue_ActiveMessageMetadata(userStepName, startTimeNanos);
  }
}
