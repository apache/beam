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
package org.apache.beam.fn.harness.stream;

import static org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.base.Preconditions.checkArgument;

import com.google.auto.value.AutoValue;
import java.util.List;
import org.apache.beam.sdk.fn.channel.ManagedChannelFactory;
import org.apache.beam.sdk.fn.stream.OutboundObserverFactory;
import org.apache.beam.sdk.options.ExperimentalOptions;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.SdkHarnessOptions;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.CallOptions;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Channel;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ClientCall;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ClientInterceptor;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.MethodDescriptor;
import org.apache.beam.vendor.guava.v32_1_2_jre.com.google.common.collect.ImmutableList;

/**
 * Configures paired {@link ManagedChannelFactory} and {@link OutboundObserverFactory} instances for
 * each client-side stream type in the Java SDK harness.
 */
@AutoValue
public abstract class HarnessStreamFactories {
  /**
   * Maximum gRPC {@code onReadyThreshold} in bytes (1 GiB). Capped below {@link Integer#MAX_VALUE}
   * because gRPC tracks queued outbound bytes in a signed 32-bit {@code int} ({@code
   * AbstractStream.TransportState.numSentBytesQueued}), which would overflow if a large message
   * pushed queued bytes past {@link Integer#MAX_VALUE}.
   */
  static final int MAX_ON_READY_THRESHOLD_BYTES = 1 << 30;

  /**
   * A paired {@link ManagedChannelFactory} and {@link OutboundObserverFactory} for a single stream
   * type.
   */
  @AutoValue
  public abstract static class StreamFactory {
    public abstract ManagedChannelFactory getChannelFactory();

    public abstract OutboundObserverFactory getOutboundObserverFactory();

    public static StreamFactory create(
        ManagedChannelFactory channelFactory, OutboundObserverFactory outboundObserverFactory) {
      return new AutoValue_HarnessStreamFactories_StreamFactory(
          channelFactory, outboundObserverFactory);
    }

    public StreamFactory withInterceptors(List<ClientInterceptor> interceptors) {
      return create(
          getChannelFactory().withInterceptors(interceptors), getOutboundObserverFactory());
    }
  }

  /**
   * Returns the base {@link ManagedChannelFactory} for RPCs that do not use a per-stream {@link
   * StreamFactory} (such as logging and status).
   */
  public abstract ManagedChannelFactory getBaseChannelFactory();

  /** Returns the {@link StreamFactory} used for Beam Fn Data streams. */
  public abstract StreamFactory getData();

  /** Returns the {@link StreamFactory} used for Beam Fn State streams. */
  public abstract StreamFactory getState();

  /** Returns the {@link StreamFactory} used for the Beam Fn Control stream. */
  public abstract StreamFactory getControl();

  /**
   * Returns a {@link HarnessStreamFactories} like this one with the provided {@link
   * ClientInterceptor}s appended to the base and all per-stream {@link ManagedChannelFactory}
   * instances.
   */
  public HarnessStreamFactories withInterceptors(List<ClientInterceptor> interceptors) {
    return create(
        getBaseChannelFactory().withInterceptors(interceptors),
        getData().withInterceptors(interceptors),
        getState().withInterceptors(interceptors),
        getControl().withInterceptors(interceptors));
  }

  /**
   * Creates per-stream factories configured from {@link PipelineOptions}, selecting the base {@link
   * ManagedChannelFactory} (epoll or default) according to options.
   */
  public static HarnessStreamFactories create(PipelineOptions options) {
    ManagedChannelFactory baseChannelFactory =
        ExperimentalOptions.hasExperiment(options, "beam_fn_api_epoll")
            ? ManagedChannelFactory.createEpoll()
            : ManagedChannelFactory.createDefault();
    return create(options, baseChannelFactory);
  }

  /**
   * Creates per-stream factories configured from {@link PipelineOptions} wrapping the provided base
   * {@link ManagedChannelFactory}.
   */
  public static HarnessStreamFactories create(
      PipelineOptions options, ManagedChannelFactory baseChannelFactory) {
    SdkHarnessOptions sdkHarnessOptions = options.as(SdkHarnessOptions.class);
    return create(
        baseChannelFactory,
        createStreamFactory(
            options, baseChannelFactory, sdkHarnessOptions.getDataOutboundBufferSizeBytes()),
        createStreamFactory(
            options, baseChannelFactory, sdkHarnessOptions.getStateOutboundBufferSizeBytes()),
        createStreamFactory(
            options, baseChannelFactory, sdkHarnessOptions.getControlOutboundBufferSizeBytes()));
  }

  /** Creates a {@link HarnessStreamFactories} with explicit per-stream factories. */
  public static HarnessStreamFactories create(
      ManagedChannelFactory baseChannelFactory,
      StreamFactory data,
      StreamFactory state,
      StreamFactory control) {
    return new AutoValue_HarnessStreamFactories(baseChannelFactory, data, state, control);
  }

  /**
   * Creates a {@link HarnessStreamFactories} using the same {@link ManagedChannelFactory} and
   * {@link OutboundObserverFactory} for all stream types without modifying channel interceptors.
   */
  public static HarnessStreamFactories uniform(
      ManagedChannelFactory channelFactory, OutboundObserverFactory outboundObserverFactory) {
    StreamFactory streamFactory = StreamFactory.create(channelFactory, outboundObserverFactory);
    return create(channelFactory, streamFactory, streamFactory, streamFactory);
  }

  private static StreamFactory createStreamFactory(
      PipelineOptions options,
      ManagedChannelFactory baseChannelFactory,
      long outboundBufferSizeBytes) {
    checkArgument(
        outboundBufferSizeBytes >= 0,
        "outboundBufferSizeBytes must be non-negative: %s",
        outboundBufferSizeBytes);
    if (ExperimentalOptions.hasExperiment(options, "beam_fn_api_buffered_stream")) {
      return StreamFactory.create(
          baseChannelFactory, HarnessStreamObserverFactories.fromOptions(options));
    }
    if (outboundBufferSizeBytes > 0) {
      int onReadyThresholdBytes = clampOnReadyThresholdBytes(outboundBufferSizeBytes);
      return StreamFactory.create(
          baseChannelFactory.withInterceptors(
              ImmutableList.of(new OnReadyThresholdInterceptor(onReadyThresholdBytes))),
          OutboundObserverFactory.clientDirectWithMaxMessagesBeforeCheck(0));
    }
    return StreamFactory.create(baseChannelFactory, OutboundObserverFactory.clientDirect());
  }

  static int clampOnReadyThresholdBytes(long outboundBufferSizeBytes) {
    return (int) Math.min(outboundBufferSizeBytes, MAX_ON_READY_THRESHOLD_BYTES);
  }

  private static final class OnReadyThresholdInterceptor implements ClientInterceptor {
    private final int onReadyThresholdBytes;

    private OnReadyThresholdInterceptor(int onReadyThresholdBytes) {
      this.onReadyThresholdBytes = onReadyThresholdBytes;
    }

    @Override
    public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
        MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
      if (!method.getType().clientSendsOneMessage() && callOptions.getOnReadyThreshold() == null) {
        callOptions = callOptions.withOnReadyThreshold(onReadyThresholdBytes);
      }
      return next.newCall(method, callOptions);
    }
  }
}
