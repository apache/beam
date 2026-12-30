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

import com.google.adk.agents.BaseAgent;
import com.google.adk.sessions.BaseSessionService;
import com.google.auto.value.AutoValue;
import java.io.Serializable;
import java.util.function.Supplier;
import org.apache.beam.sdk.ml.inference.remote.BaseModelParameters;
import org.checkerframework.checker.nullness.qual.Nullable;

@AutoValue
public abstract class ADKAgentParameters implements BaseModelParameters {

  public static final String DEFAULT_APP_NAME = "beam_inference";

  public static final String DEFAULT_USER_ID = "beam_user";

  @FunctionalInterface
  public interface SerializableSupplier<T> extends Supplier<T>, Serializable {}

  public abstract SerializableSupplier<BaseAgent> getAgentFactory();

  public abstract String getAppName();

  public abstract @Nullable SerializableSupplier<BaseSessionService> getSessionServiceFactory();

  public abstract String getDefaultUserId();

  public abstract @Nullable String getDefaultSessionId();

  public static Builder builder() {
    return new AutoValue_ADKAgentParameters.Builder()
        .setAppName(DEFAULT_APP_NAME)
        .setDefaultUserId(DEFAULT_USER_ID);
  }

  @AutoValue.Builder
  public abstract static class Builder {

    public abstract Builder setAgentFactory(SerializableSupplier<BaseAgent> agentFactory);

    public abstract Builder setAppName(String appName);

    public abstract Builder setSessionServiceFactory(
        @Nullable SerializableSupplier<BaseSessionService> sessionServiceFactory);

    public abstract Builder setDefaultUserId(String defaultUserId);

    public abstract Builder setDefaultSessionId(@Nullable String defaultSessionId);

    abstract ADKAgentParameters autoBuild();

    public ADKAgentParameters build() {
      ADKAgentParameters params = autoBuild();
      if (params.getAppName().isEmpty()) {
        throw new IllegalArgumentException("appName must not be empty");
      }
      if (params.getDefaultUserId().isEmpty()) {
        throw new IllegalArgumentException("defaultUserId must not be empty");
      }
      return params;
    }
  }
}
