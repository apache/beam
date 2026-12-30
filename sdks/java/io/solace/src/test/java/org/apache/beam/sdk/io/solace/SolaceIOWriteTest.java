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
package org.apache.beam.sdk.io.solace;

import static org.apache.beam.sdk.values.TypeDescriptors.strings;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.solacesystems.jcsmp.BytesXMLMessage;
import com.solacesystems.jcsmp.DeliveryMode;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.Queue;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;
import org.apache.beam.sdk.io.solace.MockSessionServiceFactory.SessionServiceType;
import org.apache.beam.sdk.io.solace.SolaceIO.SubmissionMode;
import org.apache.beam.sdk.io.solace.SolaceIO.WriterType;
import org.apache.beam.sdk.io.solace.broker.MessageProducer;
import org.apache.beam.sdk.io.solace.broker.MessageReceiver;
import org.apache.beam.sdk.io.solace.broker.SessionService;
import org.apache.beam.sdk.io.solace.broker.SessionServiceFactory;
import org.apache.beam.sdk.io.solace.data.Solace;
import org.apache.beam.sdk.io.solace.data.Solace.Record;
import org.apache.beam.sdk.io.solace.data.SolaceDataUtils;
import org.apache.beam.sdk.io.solace.write.SolaceOutput;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.SdkHarnessOptions;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.errorhandling.BadRecord;
import org.apache.beam.sdk.transforms.errorhandling.ErrorHandler;
import org.apache.beam.sdk.transforms.errorhandling.ErrorHandlingTestUtils.ErrorSinkTransform;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class SolaceIOWriteTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private final List<String> keys = ImmutableList.of("450", "451", "452");
  private final List<String> payloads = ImmutableList.of("payload0", "payload1", "payload2");

  private PCollection<Record> getRecords(Pipeline p) {
    TestStream.Builder<KV<String, String>> kvBuilder =
        TestStream.create(KvCoder.of(AvroCoder.of(String.class), AvroCoder.of(String.class)))
            .advanceWatermarkTo(Instant.EPOCH);

    assert keys.size() == payloads.size();

    for (int k = 0; k < keys.size(); k++) {
      kvBuilder =
          kvBuilder
              .addElements(KV.of(keys.get(k), payloads.get(k)))
              .advanceProcessingTime(Duration.standardSeconds(60));
    }

    TestStream<KV<String, String>> testStream = kvBuilder.advanceWatermarkToInfinity();
    PCollection<KV<String, String>> kvs = p.apply("Test stream", testStream);

    return kvs.apply(
        "To Record",
        MapElements.into(TypeDescriptor.of(Record.class))
            .via(kv -> SolaceDataUtils.getSolaceRecord(kv.getValue(), kv.getKey())));
  }

  private PCollection<Record> getRecordsForEachPayloadTypes(Pipeline p) {
    TestStream.Builder<Record.PayloadType> kvBuilder =
        TestStream.create(AvroCoder.of(Record.PayloadType.class)).advanceWatermarkTo(Instant.EPOCH);

    for (var payloadType : Record.PayloadType.values()) {
      kvBuilder =
          kvBuilder.addElements(payloadType).advanceProcessingTime(Duration.standardSeconds(60));
    }

    TestStream<Record.PayloadType> testStream = kvBuilder.advanceWatermarkToInfinity();

    return p.apply("Test stream ", testStream)
        .apply(
            "To Record",
            MapElements.into(TypeDescriptor.of(Record.class))
                .via(
                    payloadType ->
                        Solace.Record.builder()
                            .setMessageId(payloadType.name().toLowerCase())
                            .setPayloadType(payloadType)
                            .setPayload(
                                ("payload-" + payloadType.name()).getBytes(StandardCharsets.UTF_8))
                            .build()));
  }

  private SolaceOutput getWriteTransform(
      SubmissionMode mode,
      WriterType writerType,
      Pipeline p,
      ErrorHandler<BadRecord, ?> errorHandler) {
    return getWriteTransform(
        mode, writerType, p, errorHandler, SessionServiceType.WITH_SUCCEEDING_PRODUCER);
  }

  private SolaceOutput getWriteTransform(
      SubmissionMode mode,
      WriterType writerType,
      Pipeline p,
      ErrorHandler<BadRecord, ?> errorHandler,
      SessionServiceType sessionServiceType) {
    SessionServiceFactory fakeSessionServiceFactory =
        MockSessionServiceFactory.builder()
            .mode(mode)
            .sessionServiceType(sessionServiceType)
            .build();

    PCollection<Record> records = getRecords(p);
    return records.apply(
        "Write to Solace",
        SolaceIO.write()
            .to(Solace.Queue.fromName("queue"))
            .withSubmissionMode(mode)
            .withWriterType(writerType)
            .withDeliveryMode(DeliveryMode.PERSISTENT)
            .withSessionServiceFactory(fakeSessionServiceFactory)
            .withErrorHandler(errorHandler));
  }

  private static PCollection<String> getIdsPCollection(SolaceOutput output) {
    return output
        .getSuccessfulPublish()
        .apply(
            "Get message ids", MapElements.into(strings()).via(Solace.PublishResult::getMessageId));
  }

  @Test
  public void testWriteLatencyStreaming() throws Exception {
    SubmissionMode mode = SubmissionMode.LOWER_LATENCY;
    WriterType writerType = WriterType.STREAMING;

    ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());
    SolaceOutput output = getWriteTransform(mode, writerType, pipeline, errorHandler);
    PCollection<String> ids = getIdsPCollection(output);

    PAssert.that(ids).containsInAnyOrder(keys);
    errorHandler.close();
    PAssert.that(errorHandler.getOutput()).empty();

    pipeline.run();
  }

  @Test
  public void testWriteThroughputStreaming() throws Exception {
    SubmissionMode mode = SubmissionMode.HIGHER_THROUGHPUT;
    WriterType writerType = WriterType.STREAMING;
    ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());
    SolaceOutput output = getWriteTransform(mode, writerType, pipeline, errorHandler);
    PCollection<String> ids = getIdsPCollection(output);

    PAssert.that(ids).containsInAnyOrder(keys);
    errorHandler.close();
    PAssert.that(errorHandler.getOutput()).empty();

    pipeline.run();
  }

  @Test
  public void testWriteLatencyBatched() throws Exception {
    SubmissionMode mode = SubmissionMode.LOWER_LATENCY;
    WriterType writerType = WriterType.BATCHED;
    ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());
    SolaceOutput output = getWriteTransform(mode, writerType, pipeline, errorHandler);
    PCollection<String> ids = getIdsPCollection(output);

    PAssert.that(ids).containsInAnyOrder(keys);
    errorHandler.close();
    PAssert.that(errorHandler.getOutput()).empty();
    pipeline.run();
  }

  @Test
  public void testWriteThroughputBatched() throws Exception {
    SubmissionMode mode = SubmissionMode.HIGHER_THROUGHPUT;
    WriterType writerType = WriterType.BATCHED;
    ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());
    SolaceOutput output = getWriteTransform(mode, writerType, pipeline, errorHandler);
    PCollection<String> ids = getIdsPCollection(output);

    PAssert.that(ids).containsInAnyOrder(keys);
    errorHandler.close();
    PAssert.that(errorHandler.getOutput()).empty();
    pipeline.run();
  }

  @Test
  public void testWriteMixedPayloadTypesStreaming() throws Exception {
    PCollection<Record> records = getRecordsForEachPayloadTypes(pipeline);

    ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());

    SolaceOutput output =
        records.apply(
            "Write mixed records",
            SolaceIO.write()
                .to(Solace.Queue.fromName("queue"))
                .withSubmissionMode(SubmissionMode.LOWER_LATENCY)
                .withWriterType(WriterType.STREAMING)
                .withDeliveryMode(DeliveryMode.PERSISTENT)
                .withSessionServiceFactory(MockSessionServiceFactory.builder().build())
                .withErrorHandler(errorHandler));

    var expectedIds =
        Stream.of(Record.PayloadType.values())
            .map(payloadType -> payloadType.name().toLowerCase())
            .collect(Collectors.toList());
    PAssert.that(getIdsPCollection(output)).containsInAnyOrder(expectedIds);
    errorHandler.close();
    PAssert.that(errorHandler.getOutput()).empty();
    pipeline.run();
  }

  @Test
  public void testWriteMixedPayloadTypesBatched() throws Exception {
    PCollection<Record> records = getRecordsForEachPayloadTypes(pipeline);

    ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());
    SolaceOutput output =
        records.apply(
            "Write mixed records",
            SolaceIO.write()
                .to(Solace.Queue.fromName("queue"))
                .withSubmissionMode(SubmissionMode.HIGHER_THROUGHPUT)
                .withWriterType(WriterType.BATCHED)
                .withDeliveryMode(DeliveryMode.PERSISTENT)
                .withSessionServiceFactory(MockSessionServiceFactory.builder().build())
                .withErrorHandler(errorHandler));

    var expectedIds =
        Stream.of(Record.PayloadType.values())
            .map(payloadType -> payloadType.name().toLowerCase())
            .collect(Collectors.toList());
    PAssert.that(getIdsPCollection(output)).containsInAnyOrder(expectedIds);
    errorHandler.close();
    PAssert.that(errorHandler.getOutput()).empty();
    pipeline.run();
  }

  @Test
  public void testWriteWithFailedRecords() throws Exception {
    SubmissionMode mode = SubmissionMode.HIGHER_THROUGHPUT;
    WriterType writerType = WriterType.BATCHED;
    ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());

    SessionServiceFactory fakeSessionServiceFactory =
        MockSessionServiceFactory.builder()
            .mode(mode)
            .sessionServiceType(SessionServiceType.WITH_FAILING_PRODUCER)
            .build();

    PCollection<Record> records = getRecords(pipeline);
    SolaceOutput output =
        records.apply(
            "Write to Solace",
            SolaceIO.write()
                .to(Solace.Queue.fromName("queue"))
                .withSubmissionMode(mode)
                .withWriterType(writerType)
                .withDeliveryMode(DeliveryMode.PERSISTENT)
                .withSessionServiceFactory(fakeSessionServiceFactory)
                .withErrorHandler(errorHandler));

    PCollection<String> ids = getIdsPCollection(output);

    PAssert.that(ids).empty();
    errorHandler.close();
    PAssert.thatSingleton(Objects.requireNonNull(errorHandler.getOutput()))
        .isEqualTo((long) payloads.size());
    pipeline.run();
  }

  @Test
  public void testWriteLatencyStreamingWithDelayedAck() throws Exception {
    SubmissionMode mode = SubmissionMode.LOWER_LATENCY;
    WriterType writerType = WriterType.STREAMING;

    ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());
    SolaceOutput output =
        getWriteTransform(
            mode, writerType, pipeline, errorHandler, SessionServiceType.WITH_DELAYED_PRODUCER);
    PCollection<String> ids = getIdsPCollection(output);

    PAssert.that(ids).containsInAnyOrder(keys);
    errorHandler.close();
    PAssert.that(errorHandler.getOutput()).empty();

    pipeline.run();
  }

  @Test
  public void testWriteLatencyBatchedWithDelayedAck() throws Exception {
    SubmissionMode mode = SubmissionMode.LOWER_LATENCY;
    WriterType writerType = WriterType.BATCHED;

    ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());
    SolaceOutput output =
        getWriteTransform(
            mode, writerType, pipeline, errorHandler, SessionServiceType.WITH_DELAYED_PRODUCER);
    PCollection<String> ids = getIdsPCollection(output);

    PAssert.that(ids).containsInAnyOrder(keys);
    errorHandler.close();
    PAssert.that(errorHandler.getOutput()).empty();

    pipeline.run();
  }

  @Test
  public void testWriteWithExceptionRecords() throws Exception {
    SubmissionMode mode = SubmissionMode.HIGHER_THROUGHPUT;
    WriterType writerType = WriterType.BATCHED;
    ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
        pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());

    SessionServiceFactory fakeSessionServiceFactory =
        MockSessionServiceFactory.builder()
            .mode(mode)
            .sessionServiceType(SessionServiceType.WITH_EXCEPTION_PRODUCER)
            .build();

    PCollection<Record> records = getRecords(pipeline);
    SolaceOutput output =
        records.apply(
            "Write to Solace",
            SolaceIO.write()
                .to(Solace.Queue.fromName("queue"))
                .withSubmissionMode(mode)
                .withWriterType(writerType)
                .withDeliveryMode(DeliveryMode.PERSISTENT)
                .withSessionServiceFactory(fakeSessionServiceFactory)
                .withErrorHandler(errorHandler));

    PCollection<String> ids = getIdsPCollection(output);

    PAssert.that(ids).empty();
    errorHandler.close();
    PAssert.thatSingleton(Objects.requireNonNull(errorHandler.getOutput()))
        .isEqualTo((long) payloads.size());
    pipeline.run();
  }

  @Test
  public void testWithEnableOpenTelemetryTracingConfiguration() {
    SolaceIO.Write<Record> defaultWrite = SolaceIO.write();
    assertFalse(defaultWrite.getEnableOpenTelemetryTracing());

    SolaceIO.Write<Record> writeWithTracing = SolaceIO.write().withEnableOpenTelemetryTracing();
    assertTrue(writeWithTracing.getEnableOpenTelemetryTracing());
  }

  @Test
  public void testWriteWithOpenTelemetryTracingStreaming() throws Exception {
    runWriteWithOpenTelemetryTracingTest(WriterType.STREAMING);
  }

  @Test
  public void testWriteWithOpenTelemetryTracingBatched() throws Exception {
    runWriteWithOpenTelemetryTracingTest(WriterType.BATCHED);
  }

  private void runWriteWithOpenTelemetryTracingTest(WriterType writerType) throws Exception {
    InMemorySpanExporter spanExporter = InMemorySpanExporter.create();
    SdkTracerProvider tracerProvider =
        SdkTracerProvider.builder()
            .setSampler(Sampler.alwaysOn())
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build();
    GlobalOpenTelemetry.resetForTest();
    OpenTelemetrySdk openTelemetry =
        OpenTelemetrySdk.builder().setTracerProvider(tracerProvider).buildAndRegisterGlobal();
    pipeline.getOptions().as(SdkHarnessOptions.class).setOpenTelemetry(openTelemetry);
    MockProducer.clearPublishedRecords();

    try {
      ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
          pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());

      PCollection<Record> records = getRecords(pipeline);
      SolaceOutput output =
          records.apply(
              "Write to Solace",
              SolaceIO.write()
                  .to(Solace.Queue.fromName("queue"))
                  .withSubmissionMode(SubmissionMode.LOWER_LATENCY)
                  .withWriterType(writerType)
                  .withDeliveryMode(DeliveryMode.PERSISTENT)
                  .withSessionServiceFactory(
                      MockSessionServiceFactory.builder()
                          .mode(SubmissionMode.LOWER_LATENCY)
                          .sessionServiceType(SessionServiceType.WITH_SUCCEEDING_PRODUCER)
                          .build())
                  .withErrorHandler(errorHandler)
                  .withEnableOpenTelemetryTracing());

      PCollection<String> ids = getIdsPCollection(output);
      PAssert.that(ids).containsInAnyOrder(keys);
      errorHandler.close();
      PAssert.that(errorHandler.getOutput()).empty();
      pipeline.run();

      List<SpanData> spans = spanExporter.getFinishedSpanItems();
      assertEquals(keys.size(), spans.size());
      for (SpanData span : spans) {
        assertEquals("SolaceIO.Write", span.getName());
        assertEquals(SpanKind.PRODUCER, span.getKind());
      }

      Set<String> expectedTraceparents =
          spans.stream()
              .map(
                  s ->
                      String.format(
                          "00-%s-%s-%s",
                          s.getTraceId(),
                          s.getSpanId(),
                          s.getSpanContext().getTraceFlags().asHex()))
              .collect(Collectors.toSet());

      List<Record> publishedRecords = MockProducer.getPublishedRecords();
      assertEquals(keys.size(), publishedRecords.size());
      for (Record publishedRecord : publishedRecords) {
        Solace.UserPropertyValue traceparentProp =
            publishedRecord.getUserProperties().get("traceparent");
        assertNotNull(traceparentProp);
        String traceparent = traceparentProp.getString();
        assertNotNull(traceparent);
        assertTrue(
            "Unexpected traceparent: " + traceparent + ", expected one of: " + expectedTraceparents,
            expectedTraceparents.contains(traceparent));

        BytesXMLMessage jcsmpMsg = Solace.SolaceRecordMapper.toMessage(publishedRecord);
        assertNotNull(jcsmpMsg.getProperties());
        assertEquals(traceparent, jcsmpMsg.getProperties().getString("traceparent"));
      }
    } finally {
      MockProducer.clearPublishedRecords();
      tracerProvider.close();
      GlobalOpenTelemetry.resetForTest();
    }
  }

  @Test
  public void testOpenTelemetryTraceContextPropagationConsumerToProducer() {
    String traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
    String upstreamSpanId = "00f067aa0ba902b7";
    String incomingTraceparent = "00-" + traceId + "-" + upstreamSpanId + "-01";
    String incomingTracestate = "congo=t61rcWkgMzE";

    InMemorySpanExporter spanExporter = InMemorySpanExporter.create();
    SdkTracerProvider tracerProvider =
        SdkTracerProvider.builder()
            .setSampler(Sampler.alwaysOn())
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build();
    GlobalOpenTelemetry.resetForTest();
    OpenTelemetrySdk openTelemetry =
        OpenTelemetrySdk.builder().setTracerProvider(tracerProvider).buildAndRegisterGlobal();
    pipeline.getOptions().as(SdkHarnessOptions.class).setOpenTelemetry(openTelemetry);

    try {
      Record inputRecord =
          Record.builder()
              .setMessageId("id0")
              .setPayload("payload_test0".getBytes(StandardCharsets.UTF_8))
              .setUserProperties(
                  ImmutableMap.of(
                      "traceparent", Solace.UserPropertyValue.of(incomingTraceparent),
                      "tracestate", Solace.UserPropertyValue.of(incomingTracestate),
                      "customKey", Solace.UserPropertyValue.of("customVal")))
              .build();

      PCollection<Record> propagated =
          pipeline
              .apply(Create.of(inputRecord))
              .apply(
                  "Extract OpenTelemetry context",
                  ParDo.of(new SolaceIO.OpenTelemetryHeaderConsumer<>()))
              .apply(
                  "Propagate OpenTelemetry context",
                  ParDo.of(new SolaceIO.OpenTelemetryHeaderPropagator()));

      PCollection<Map<String, String>> outputProps =
          propagated.apply(
              MapElements.into(new TypeDescriptor<Map<String, String>>() {})
                  .via(
                      r ->
                          ImmutableMap.of(
                              "traceparent",
                              Objects.requireNonNull(
                                  r.getUserProperties().get("traceparent").getString()),
                              "tracestate",
                              Objects.requireNonNull(
                                  r.getUserProperties().get("tracestate").getString()),
                              "customKey",
                              Objects.requireNonNull(
                                  r.getUserProperties().get("customKey").getString()))));

      PAssert.thatSingleton(outputProps)
          .satisfies(
              props -> {
                assertEquals("customVal", props.get("customKey"));
                assertEquals(incomingTracestate, props.get("tracestate"));
                assertTrue(props.get("traceparent").startsWith("00-" + traceId + "-"));
                return null;
              });

      pipeline.run();

      List<SpanData> spans = spanExporter.getFinishedSpanItems();
      assertEquals(2, spans.size());

      SpanData readSpan =
          spans.stream()
              .filter(s -> "SolaceIO.Read".equals(s.getName()))
              .findFirst()
              .orElseThrow(AssertionError::new);
      SpanData writeSpan =
          spans.stream()
              .filter(s -> "SolaceIO.Write".equals(s.getName()))
              .findFirst()
              .orElseThrow(AssertionError::new);

      assertEquals(SpanKind.CONSUMER, readSpan.getKind());
      assertEquals(traceId, readSpan.getTraceId());
      assertEquals(upstreamSpanId, readSpan.getParentSpanId());

      assertEquals(SpanKind.PRODUCER, writeSpan.getKind());
      assertEquals(traceId, writeSpan.getTraceId());
      assertEquals(readSpan.getSpanId(), writeSpan.getParentSpanId());
    } finally {
      tracerProvider.close();
      GlobalOpenTelemetry.resetForTest();
    }
  }

  @Test
  public void testWriteClosesAllSessionsAfterPipelineFinishesStreaming() throws Exception {
    runWriteClosesAllSessionsAfterPipelineFinishes(WriterType.STREAMING);
  }

  @Test
  public void testWriteClosesAllSessionsAfterPipelineFinishesBatched() throws Exception {
    runWriteClosesAllSessionsAfterPipelineFinishes(WriterType.BATCHED);
  }

  @Test
  public void testWriteClosesAllSessionsWhenPipelineFails() {
    UUID testId = UUID.randomUUID();
    SessionServiceFactory trackingFactory =
        new TrackingSessionServiceFactory(
            testId,
            MockSessionServiceFactory.builder()
                .mode(SubmissionMode.HIGHER_THROUGHPUT)
                .sessionServiceType(SessionServiceType.WITH_SUCCEEDING_PRODUCER)
                .build());

    PipelineOptions options = PipelineOptionsFactory.fromArgs("--blockOnRun=false").create();
    Pipeline failingPipeline = Pipeline.create(options);

    TestStream<KV<String, String>> singleRecordStream =
        TestStream.create(KvCoder.of(AvroCoder.of(String.class), AvroCoder.of(String.class)))
            .advanceWatermarkTo(Instant.EPOCH)
            .addElements(KV.of("450", "payload0"))
            .advanceProcessingTime(Duration.standardSeconds(60))
            .advanceWatermarkToInfinity();

    try {
      SolaceOutput output =
          failingPipeline
              .apply("Single record stream", singleRecordStream)
              .apply(
                  "To Record",
                  MapElements.into(TypeDescriptor.of(Record.class))
                      .via(kv -> SolaceDataUtils.getSolaceRecord(kv.getValue(), kv.getKey())))
              .apply(
                  "Write to Solace",
                  SolaceIO.write()
                      .to(Solace.Queue.fromName("queue"))
                      .withSubmissionMode(SubmissionMode.HIGHER_THROUGHPUT)
                      .withWriterType(WriterType.BATCHED)
                      .withDeliveryMode(DeliveryMode.PERSISTENT)
                      .withNumberOfClientsPerWorker(1)
                      .withNumShards(1)
                      .withSessionServiceFactory(trackingFactory));

      output.getSuccessfulPublish().apply("Fail downstream", ParDo.of(new FailingPublishFn()));

      PipelineResult result = failingPipeline.run();
      assertThrows(Pipeline.PipelineExecutionException.class, result::waitUntilFinish);
      // DirectRunner reports the user exception before its driver thread completes asynchronous
      // registry.cleanup() (@Teardown) and transitions pipelineState to FAILED.
      assertEquals(
          PipelineResult.State.FAILED, result.waitUntilFinish(Duration.standardSeconds(5)));

      ConcurrentLinkedQueue<TrackingSessionService> created =
          TrackingSessionServiceFactory.CREATED.get(testId);
      assertNotNull(created);
      assertFalse(created.isEmpty());
      for (TrackingSessionService session : created) {
        assertEquals(
            "Expected each write session to be closed exactly once after pipeline failure",
            1,
            session.closeCount.get());
      }
    } finally {
      TrackingSessionServiceFactory.CREATED.remove(testId);
    }
  }

  private void runWriteClosesAllSessionsAfterPipelineFinishes(WriterType writerType)
      throws Exception {
    UUID testId = UUID.randomUUID();
    SessionServiceFactory trackingFactory =
        new TrackingSessionServiceFactory(
            testId,
            MockSessionServiceFactory.builder()
                .mode(SubmissionMode.HIGHER_THROUGHPUT)
                .sessionServiceType(SessionServiceType.WITH_SUCCEEDING_PRODUCER)
                .build());

    List<String> multiBundleKeys = ImmutableList.of("500", "501", "502", "503", "504", "505");
    TestStream.Builder<KV<String, String>> kvBuilder =
        TestStream.create(KvCoder.of(AvroCoder.of(String.class), AvroCoder.of(String.class)))
            .advanceWatermarkTo(Instant.EPOCH);
    for (String key : multiBundleKeys) {
      kvBuilder =
          kvBuilder
              .addElements(KV.of(key, "payload-" + key))
              .advanceProcessingTime(Duration.standardSeconds(60));
    }
    PCollection<Record> records =
        pipeline
            .apply("Multi-bundle test stream", kvBuilder.advanceWatermarkToInfinity())
            .apply(
                "To Record",
                MapElements.into(TypeDescriptor.of(Record.class))
                    .via(kv -> SolaceDataUtils.getSolaceRecord(kv.getValue(), kv.getKey())));

    try {
      ErrorHandler<BadRecord, PCollection<Long>> errorHandler =
          pipeline.registerBadRecordErrorHandler(new ErrorSinkTransform());

      SolaceOutput output =
          records.apply(
              "Write to Solace",
              SolaceIO.write()
                  .to(Solace.Queue.fromName("queue"))
                  .withSubmissionMode(SubmissionMode.HIGHER_THROUGHPUT)
                  .withWriterType(writerType)
                  .withDeliveryMode(DeliveryMode.PERSISTENT)
                  .withNumberOfClientsPerWorker(2)
                  .withNumShards(2)
                  .withSessionServiceFactory(trackingFactory)
                  .withErrorHandler(errorHandler));

      PAssert.that(getIdsPCollection(output)).containsInAnyOrder(multiBundleKeys);
      errorHandler.close();
      PAssert.that(errorHandler.getOutput()).empty();

      pipeline.run().waitUntilFinish();

      ConcurrentLinkedQueue<TrackingSessionService> created =
          TrackingSessionServiceFactory.CREATED.get(testId);
      assertNotNull(created);
      assertTrue(
          "Expected multiple pooled sessions to be exercised, got " + created.size(),
          created.size() > 1);
      assertTrue(
          "Expected at most numberOfClientsPerWorker=2 sessions, got " + created.size(),
          created.size() <= 2);
      for (TrackingSessionService session : created) {
        assertEquals(
            "Expected each write session to be closed exactly once after TestPipeline finished",
            1,
            session.closeCount.get());
      }
    } finally {
      TrackingSessionServiceFactory.CREATED.remove(testId);
    }
  }

  private static final class FailingPublishFn extends DoFn<Solace.PublishResult, Void> {
    @ProcessElement
    public void processElement(@Element Solace.PublishResult element) {
      if (element.getPublished()) {
        throw new RuntimeException("Simulated downstream failure for " + element.getMessageId());
      }
    }
  }

  private static final class TrackingSessionServiceFactory extends SessionServiceFactory {
    static final ConcurrentHashMap<UUID, ConcurrentLinkedQueue<TrackingSessionService>> CREATED =
        new ConcurrentHashMap<>();

    private final UUID testId;
    private final SessionServiceFactory delegate;

    TrackingSessionServiceFactory(UUID testId, SessionServiceFactory delegate) {
      this.testId = testId;
      this.delegate = delegate;
    }

    @Override
    public SessionService create() {
      Queue queue = getQueue();
      if (queue != null) {
        delegate.setQueue(queue);
      }
      SubmissionMode mode = getSubmissionMode();
      if (mode != null) {
        delegate.setSubmissionMode(mode);
      }
      TrackingSessionService tracking = new TrackingSessionService(delegate.create());
      CREATED.computeIfAbsent(testId, k -> new ConcurrentLinkedQueue<>()).add(tracking);
      return tracking;
    }

    @Override
    public boolean equals(@Nullable Object other) {
      if (!(other instanceof TrackingSessionServiceFactory)) {
        return false;
      }
      TrackingSessionServiceFactory that = (TrackingSessionServiceFactory) other;
      return testId.equals(that.testId) && delegate.equals(that.delegate);
    }

    @Override
    public int hashCode() {
      return Objects.hash(testId, delegate);
    }
  }

  private static final class TrackingSessionService extends SessionService {
    private final SessionService delegate;
    final AtomicInteger closeCount = new AtomicInteger();

    TrackingSessionService(SessionService delegate) {
      this.delegate = delegate;
    }

    @Override
    public void connect() {
      delegate.connect();
    }

    @Override
    public void close() {
      closeCount.incrementAndGet();
      delegate.close();
    }

    @Override
    public MessageReceiver getReceiver() {
      return delegate.getReceiver();
    }

    @Override
    public MessageProducer getInitializedProducer(SubmissionMode mode) {
      if (closeCount.get() > 0) {
        throw new IllegalStateException("TrackingSessionService is already closed");
      }
      return delegate.getInitializedProducer(mode);
    }

    @Override
    public JCSMPProperties getSessionProperties() {
      return delegate.getSessionProperties();
    }

    @Override
    public boolean equals(@Nullable Object other) {
      return this == other;
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(this);
    }
  }
}
