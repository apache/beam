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
package org.apache.beam.runners.fnexecution;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.net.HostAndPort;
import com.google.common.util.concurrent.Uninterruptibles;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.model.fnexecution.v1.BeamFnApi.Elements;
import org.apache.beam.model.fnexecution.v1.BeamFnDataGrpc;
import org.apache.beam.model.pipeline.v1.Endpoints;
import org.apache.beam.model.pipeline.v1.Endpoints.ApiServiceDescriptor;
import org.apache.beam.sdk.fn.channel.ManagedChannelFactory;
import org.apache.beam.sdk.fn.server.ServerFactory;
import org.apache.beam.sdk.fn.test.TestStreams;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.ManagedChannel;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.Server;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.CallStreamObserver;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.stub.StreamObserver;
import org.apache.beam.vendor.grpc.v1p69p0.io.grpc.testing.GrpcCleanupRule;
import org.apache.beam.vendor.grpc.v1p69p0.io.netty.channel.epoll.Epoll;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;

/** Tests for {@link ServerFactory}. */
public class ServerFactoryTest {
  @Rule public transient Timeout globalTimeout = Timeout.seconds(600);
  private static final BeamFnApi.Elements CLIENT_DATA =
      BeamFnApi.Elements.newBuilder()
          .addData(BeamFnApi.Elements.Data.newBuilder().setInstructionId("1"))
          .build();
  private static final BeamFnApi.Elements SERVER_DATA =
      BeamFnApi.Elements.newBuilder()
          .addData(BeamFnApi.Elements.Data.newBuilder().setInstructionId("1"))
          .build();

  @Rule
  public GrpcCleanupRule grpcCleanupRule = new GrpcCleanupRule().setTimeout(10, TimeUnit.SECONDS);

  @Test
  public void defaultServerWorks() throws Exception {
    Endpoints.ApiServiceDescriptor apiServiceDescriptor =
        runTestUsing(ServerFactory.createDefault(), ManagedChannelFactory.createDefault());
    HostAndPort hostAndPort = HostAndPort.fromString(apiServiceDescriptor.getUrl());
    assertThat(
        hostAndPort.getHost(),
        anyOf(
            equalTo(InetAddress.getLoopbackAddress().getHostName()),
            equalTo(InetAddress.getLoopbackAddress().getHostAddress())));
    assertThat(hostAndPort.getPort(), allOf(greaterThan(0), lessThan(65536)));
  }

  @Test
  public void usesUrlFactory() throws Exception {
    ServerFactory serverFactory = ServerFactory.createWithUrlFactory((host, port) -> "foo");
    CallStreamObserver<Elements> observer =
        TestStreams.withOnNext((Elements unused) -> {}).withOnCompleted(() -> {}).build();
    TestDataService service = new TestDataService(observer);
    ApiServiceDescriptor.Builder descriptorBuilder = ApiServiceDescriptor.newBuilder();
    Server server =
        grpcCleanupRule.register(
            serverFactory.allocateAddressAndCreate(ImmutableList.of(service), descriptorBuilder));
    assertThat(listenAddress(server).isLoopbackAddress(), is(true));
    assertThat(descriptorBuilder.getUrl(), is("foo"));
  }

  @Test
  public void defaultServerWithPortSupplier() throws Exception {
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    int staticPort = port;
    Endpoints.ApiServiceDescriptor apiServiceDescriptor =
        runTestUsing(
            ServerFactory.createWithPortSupplier(() -> staticPort),
            ManagedChannelFactory.createDefault());
    HostAndPort hostAndPort = HostAndPort.fromString(apiServiceDescriptor.getUrl());
    assertThat(
        hostAndPort.getHost(),
        anyOf(
            equalTo(InetAddress.getLoopbackAddress().getHostName()),
            equalTo(InetAddress.getLoopbackAddress().getHostAddress())));
    assertThat(hostAndPort.getPort(), is(staticPort));
  }

  @Test
  public void urlFactoryWithPortSupplier() throws Exception {
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    int staticPort = port;
    ServerFactory serverFactory =
        ServerFactory.createWithUrlFactoryAndPortSupplier(
            (host, p) -> "foo" + ":" + p, () -> staticPort);
    CallStreamObserver<Elements> observer =
        TestStreams.withOnNext((Elements unused) -> {}).withOnCompleted(() -> {}).build();
    TestDataService service = new TestDataService(observer);
    ApiServiceDescriptor.Builder descriptorBuilder = ApiServiceDescriptor.newBuilder();
    grpcCleanupRule.register(
        serverFactory.allocateAddressAndCreate(ImmutableList.of(service), descriptorBuilder));
    assertThat(descriptorBuilder.getUrl(), is("foo:" + staticPort));
  }

  @Test
  public void createListensOnRequestedHost() throws Exception {
    ApiServiceDescriptor descriptor =
        ApiServiceDescriptor.newBuilder().setUrl("localhost:0").build();
    Server server =
        grpcCleanupRule.register(
            ServerFactory.createDefault().create(ImmutableList.of(noOpService()), descriptor));
    assertThat(listenAddress(server).isLoopbackAddress(), is(true));
  }

  @Test
  public void createListensOnSpecificNonLoopbackHost() throws Exception {
    InetAddress nonLoopbackAddress = nonLoopbackLocalAddress();
    assumeTrue("No non-loopback local address available", nonLoopbackAddress != null);
    String url = HostAndPort.fromParts(nonLoopbackAddress.getHostAddress(), 0).toString();
    ApiServiceDescriptor descriptor = ApiServiceDescriptor.newBuilder().setUrl(url).build();
    Server server =
        grpcCleanupRule.register(
            ServerFactory.createDefault().create(ImmutableList.of(noOpService()), descriptor));
    assertThat(listenAddress(server), is(nonLoopbackAddress));
  }

  @Test
  public void createListensOnAllInterfacesWhenRequested() throws Exception {
    ApiServiceDescriptor descriptor = ApiServiceDescriptor.newBuilder().setUrl("0.0.0.0:0").build();
    Server server =
        grpcCleanupRule.register(
            ServerFactory.createDefault().create(ImmutableList.of(noOpService()), descriptor));
    assertThat(listenAddress(server).isAnyLocalAddress(), is(true));
  }

  @Test
  public void allocatedAddressListensOnLoopback() throws Exception {
    Server server =
        grpcCleanupRule.register(
            ServerFactory.createDefault()
                .allocateAddressAndCreate(
                    ImmutableList.of(noOpService()), ApiServiceDescriptor.newBuilder()));
    assertThat(listenAddress(server).isLoopbackAddress(), is(true));
  }

  @Test
  public void allocatedAddressListensOnAllInterfacesWhenRequested() throws Exception {
    Server server =
        grpcCleanupRule.register(
            ServerFactory.createWithUrlFactoryAndPortSupplierOnAllInterfaces(
                    (host, port) -> "foo", () -> 0)
                .allocateAddressAndCreate(
                    ImmutableList.of(noOpService()), ApiServiceDescriptor.newBuilder()));
    assertThat(listenAddress(server).isAnyLocalAddress(), is(true));
  }

  private static TestDataService noOpService() {
    return new TestDataService(
        TestStreams.withOnNext((Elements unused) -> {}).withOnCompleted(() -> {}).build());
  }

  private static InetAddress listenAddress(Server server) {
    return ((InetSocketAddress) server.getListenSockets().get(0)).getAddress();
  }

  @Test
  public void testCreatingEpollServer() throws Exception {
    assumeTrue(Epoll.isAvailable());
    // tcnative only supports the ipv4 address family
    assumeTrue(InetAddress.getLoopbackAddress() instanceof Inet4Address);
    Endpoints.ApiServiceDescriptor apiServiceDescriptor =
        runTestUsing(ServerFactory.createEpollSocket(), ManagedChannelFactory.createEpoll());
    HostAndPort hostAndPort = HostAndPort.fromString(apiServiceDescriptor.getUrl());
    assertThat(
        hostAndPort.getHost(),
        anyOf(
            equalTo(InetAddress.getLoopbackAddress().getHostName()),
            equalTo(InetAddress.getLoopbackAddress().getHostAddress())));
    assertThat(hostAndPort.getPort(), allOf(greaterThan(0), lessThan(65536)));
  }

  @Test
  public void testCreatingUnixDomainSocketServer() throws Exception {
    assumeTrue(Epoll.isAvailable());
    Endpoints.ApiServiceDescriptor apiServiceDescriptor =
        runTestUsing(ServerFactory.createEpollDomainSocket(), ManagedChannelFactory.createEpoll());
    assertThat(
        apiServiceDescriptor.getUrl(),
        startsWith("unix://" + System.getProperty("java.io.tmpdir")));
  }

  @Test
  public void allocatedServerListensOnlyOnLoopback() throws Exception {
    InetAddress nonLoopbackAddress = nonLoopbackLocalAddress();
    assumeTrue("No non-loopback local address available", nonLoopbackAddress != null);
    Server server =
        grpcCleanupRule.register(
            ServerFactory.createDefault()
                .allocateAddressAndCreate(
                    ImmutableList.of(new BeamFnDataGrpc.BeamFnDataImplBase() {}),
                    ApiServiceDescriptor.newBuilder()));

    assertTrue(acceptsConnections(InetAddress.getLoopbackAddress(), server.getPort()));
    assertFalse(acceptsConnections(nonLoopbackAddress, server.getPort()));
  }

  @Test
  public void createdServerForLocalhostRejectsNonLoopbackConnections() throws Exception {
    InetAddress nonLoopbackAddress = nonLoopbackLocalAddress();
    assumeTrue("No non-loopback local address available", nonLoopbackAddress != null);
    Server server =
        grpcCleanupRule.register(
            ServerFactory.createDefault()
                .create(
                    ImmutableList.of(new BeamFnDataGrpc.BeamFnDataImplBase() {}),
                    ApiServiceDescriptor.newBuilder().setUrl("localhost:0").build()));

    assertTrue(acceptsConnections(listenAddress(server), server.getPort()));
    assertFalse(acceptsConnections(nonLoopbackAddress, server.getPort()));
  }

  @Test
  public void createdServerAcceptsNonLoopbackConnectionsWhenRequested() throws Exception {
    InetAddress nonLoopbackAddress = nonLoopbackLocalAddress();
    assumeTrue("No non-loopback local address available", nonLoopbackAddress != null);
    String wildcardUrl = nonLoopbackAddress instanceof Inet4Address ? "0.0.0.0:0" : "[::]:0";
    Server server =
        grpcCleanupRule.register(
            ServerFactory.createDefault()
                .create(
                    ImmutableList.of(new BeamFnDataGrpc.BeamFnDataImplBase() {}),
                    ApiServiceDescriptor.newBuilder().setUrl(wildcardUrl).build()));

    assertTrue(acceptsConnections(nonLoopbackAddress, server.getPort()));
  }

  /** Returns a non-loopback address of a local network interface, or null if there is none. */
  public static @Nullable InetAddress nonLoopbackLocalAddress() throws SocketException {
    for (NetworkInterface networkInterface :
        Collections.list(NetworkInterface.getNetworkInterfaces())) {
      // A point-to-point interface may not accept connections to its own address.
      if (!networkInterface.isUp()
          || networkInterface.isLoopback()
          || networkInterface.isPointToPoint()) {
        continue;
      }
      for (InetAddress address : Collections.list(networkInterface.getInetAddresses())) {
        if (!address.isLoopbackAddress() && !address.isLinkLocalAddress()) {
          return address;
        }
      }
    }
    return null;
  }

  /** Returns whether a TCP connection to the given address and port can be established. */
  public static boolean acceptsConnections(InetAddress address, int port) {
    try (Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress(address, port), 5000);
      return true;
    } catch (IOException e) {
      return false;
    }
  }

  private Endpoints.ApiServiceDescriptor runTestUsing(
      ServerFactory serverFactory, ManagedChannelFactory channelFactory) throws Exception {
    Endpoints.ApiServiceDescriptor.Builder apiServiceDescriptorBuilder =
        Endpoints.ApiServiceDescriptor.newBuilder();

    final Collection<Elements> serverElements = new ArrayList<>();
    final CountDownLatch clientHangedUp = new CountDownLatch(1);
    CallStreamObserver<Elements> serverInboundObserver =
        TestStreams.withOnNext(serverElements::add)
            .withOnCompleted(clientHangedUp::countDown)
            .build();
    TestDataService service = new TestDataService(serverInboundObserver);
    Server server =
        serverFactory.allocateAddressAndCreate(
            ImmutableList.of(service), apiServiceDescriptorBuilder);
    assertFalse(server.isShutdown());

    ManagedChannel channel = channelFactory.forDescriptor(apiServiceDescriptorBuilder.build());
    BeamFnDataGrpc.BeamFnDataStub stub = BeamFnDataGrpc.newStub(channel);
    final Collection<BeamFnApi.Elements> clientElements = new ArrayList<>();
    final CountDownLatch serverHangedUp = new CountDownLatch(1);
    CallStreamObserver<BeamFnApi.Elements> clientInboundObserver =
        TestStreams.withOnNext(clientElements::add)
            .withOnCompleted(serverHangedUp::countDown)
            .build();

    StreamObserver<Elements> clientOutboundObserver = stub.data(clientInboundObserver);
    StreamObserver<BeamFnApi.Elements> serverOutboundObserver = service.outboundObservers.take();

    clientOutboundObserver.onNext(CLIENT_DATA);
    serverOutboundObserver.onNext(SERVER_DATA);
    clientOutboundObserver.onCompleted();
    clientHangedUp.await();
    serverOutboundObserver.onCompleted();
    serverHangedUp.await();

    assertThat(clientElements, contains(SERVER_DATA));
    assertThat(serverElements, contains(CLIENT_DATA));

    return apiServiceDescriptorBuilder.build();
  }

  /** A test gRPC service that uses the provided inbound observer for all clients. */
  private static class TestDataService extends BeamFnDataGrpc.BeamFnDataImplBase {
    private final LinkedBlockingQueue<StreamObserver<BeamFnApi.Elements>> outboundObservers;
    private final StreamObserver<BeamFnApi.Elements> inboundObserver;

    private TestDataService(StreamObserver<BeamFnApi.Elements> inboundObserver) {
      this.inboundObserver = inboundObserver;
      this.outboundObservers = new LinkedBlockingQueue<>();
    }

    @Override
    public StreamObserver<BeamFnApi.Elements> data(
        StreamObserver<BeamFnApi.Elements> outboundObserver) {
      Uninterruptibles.putUninterruptibly(outboundObservers, outboundObserver);
      return inboundObserver;
    }
  }
}
