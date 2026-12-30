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
package org.apache.beam.sdk.ml.inference.adk;

import com.google.auto.value.AutoValue;
import org.apache.beam.sdk.ml.inference.remote.BaseResponse;
import org.checkerframework.checker.nullness.qual.Nullable;

@AutoValue
public abstract class ADKAgentResponse implements BaseResponse {

  public abstract String getResponseText();

  public abstract @Nullable String getAgentName();

  public static ADKAgentResponse create(String responseText) {
    return builder().setResponseText(responseText).build();
  }

  public static ADKAgentResponse create(String responseText, @Nullable String agentName) {
    return builder().setResponseText(responseText).setAgentName(agentName).build();
  }

  public static Builder builder() {
    return new AutoValue_ADKAgentResponse.Builder();
  }

  @AutoValue.Builder
  public abstract static class Builder {

    public abstract Builder setResponseText(String responseText);

    public abstract Builder setAgentName(@Nullable String agentName);

    public abstract ADKAgentResponse build();
  }
}
