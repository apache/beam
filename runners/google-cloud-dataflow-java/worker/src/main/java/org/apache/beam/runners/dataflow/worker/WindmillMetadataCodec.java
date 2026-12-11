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

import io.opentelemetry.context.Context;
import java.io.IOException;
import java.io.InputStream;
import java.util.Collection;
import org.apache.beam.model.fnexecution.v1.BeamFnApi;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.PaneInfo.PaneInfoCoder;
import org.apache.beam.sdk.util.ByteStringOutputStream;
import org.apache.beam.sdk.values.CausedByDrain;
import org.apache.beam.sdk.values.ValueKind;
import org.apache.beam.sdk.values.WindowedValue;
import org.apache.beam.sdk.values.WindowedValues;
import org.apache.beam.sdk.values.WindowedValues.FullWindowedValueCoder;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.ByteString;
import org.apache.beam.vendor.grpc.v1p69p0.com.google.protobuf.CodedOutputStream;
import org.checkerframework.checker.nullness.qual.Nullable;

/** Helpers for encoding and decoding Windmill message metadata payloads. */
final class WindmillMetadataCodec {

  private static final int VALUE_KIND_COUNT = ValueKind.values().length;

  private static final byte[] @Nullable [] NON_TRACED_METADATA_BYTES =
      buildNonTracedMetadataBytes();

  private WindmillMetadataCodec() {}

  private static byte[] @Nullable [] buildNonTracedMetadataBytes() {
    ValueKind[] valueKinds = ValueKind.values();
    byte[] @Nullable [] table = new byte[VALUE_KIND_COUNT * 2][];
    for (int drainBit = 0; drainBit <= 1; drainBit++) {
      CausedByDrain drain = drainBit == 1 ? CausedByDrain.CAUSED_BY_DRAIN : CausedByDrain.NORMAL;
      for (ValueKind vk : valueKinds) {
        if (drain == CausedByDrain.NORMAL && vk == ValueKind.INSERT) {
          continue;
        }
        BeamFnApi.Elements.ElementMetadata.Builder builder =
            BeamFnApi.Elements.ElementMetadata.newBuilder();
        if (drain == CausedByDrain.CAUSED_BY_DRAIN) {
          builder.setDrain(BeamFnApi.Elements.DrainMode.Enum.DRAINING);
        }
        if (vk != ValueKind.INSERT) {
          builder.setValueKind(WindmillValueKindHelper.toProto(vk));
        }
        table[nonTracedMetadataIndex(drain, vk)] = builder.buildPartial().toByteArray();
      }
    }
    return table;
  }

  private static int nonTracedMetadataIndex(CausedByDrain causedByDrain, ValueKind valueKind) {
    return (causedByDrain == CausedByDrain.CAUSED_BY_DRAIN ? VALUE_KIND_COUNT : 0)
        + valueKind.ordinal();
  }

  @SuppressWarnings("ReferenceEquality")
  private static boolean hasNonDefaultElementMetadata(
      BeamFnApi.Elements.@Nullable ElementMetadata metadata) {
    if (metadata == null || metadata == BeamFnApi.Elements.ElementMetadata.getDefaultInstance()) {
      return false;
    }
    int drainValue = metadata.getDrainValue();
    if (drainValue != BeamFnApi.Elements.DrainMode.Enum.UNSPECIFIED_VALUE
        && drainValue != BeamFnApi.Elements.DrainMode.Enum.NOT_DRAINING_VALUE) {
      return true;
    }
    int valueKindValue = metadata.getValueKindValue();
    if (valueKindValue != BeamFnApi.Elements.ValueKind.Enum.VALUE_KIND_UNSPECIFIED_VALUE
        && valueKindValue != BeamFnApi.Elements.ValueKind.Enum.INSERT_VALUE) {
      return true;
    }
    return (metadata.hasTraceparent() && !metadata.getTraceparent().isEmpty())
        || (metadata.hasTracestate() && !metadata.getTracestate().isEmpty())
        || !metadata.getUnknownFields().asMap().isEmpty();
  }

  static ByteString encodeMetadata(
      Coder<Collection<? extends BoundedWindow>> windowsCoder,
      Collection<? extends BoundedWindow> windows,
      PaneInfo paneInfo,
      BeamFnApi.Elements.@Nullable ElementMetadata metadata)
      throws IOException {
    ByteStringOutputStream stream = new ByteStringOutputStream();
    // element metadata is behind the experiment; omit default metadata payload
    if (metadata != null
        && WindowedValues.WindowedValueCoder.isMetadataSupported()
        && hasNonDefaultElementMetadata(metadata)) {
      PaneInfoCoder.INSTANCE.encode(paneInfo, true, stream);
      windowsCoder.encode(windows, stream, Coder.Context.NESTED);
      stream.write(metadata.toByteArray());
    } else {
      PaneInfoCoder.INSTANCE.encode(paneInfo, false, stream);
      windowsCoder.encode(windows, stream, Coder.Context.OUTER);
    }
    return stream.toByteStringAndReset();
  }

  static <T> ByteString encodeWindowedValueMetadata(
      ByteStringOutputStream stream,
      Coder<Collection<? extends BoundedWindow>> windowsCoder,
      WindowedValue<T> data,
      BeamFnApi.Elements.ElementMetadata.Builder elementMetadataBuilder,
      byte[] metadataScratch)
      throws IOException {
    boolean resetNeeded = true;
    try {
      boolean writeMetadata =
          WindowedValues.WindowedValueCoder.isMetadataSupported()
              && FullWindowedValueCoder.hasNonDefaultElementMetadata(
                  data.causedByDrain(), data.getOpenTelemetryContext(), data.getValueKind());
      if (writeMetadata) {
        PaneInfoCoder.INSTANCE.encode(data.getPaneInfo(), true, stream);
        windowsCoder.encode(data.getWindows(), stream, Coder.Context.NESTED);
        writeNonDefaultElementMetadata(stream, data, elementMetadataBuilder, metadataScratch);
      } else {
        PaneInfoCoder.INSTANCE.encode(data.getPaneInfo(), false, stream);
        windowsCoder.encode(data.getWindows(), stream, Coder.Context.OUTER);
      }
      ByteString result = stream.toByteStringAndReset();
      resetNeeded = false;
      return result;
    } finally {
      if (resetNeeded) {
        stream.reset();
      }
    }
  }

  private static <T> void writeNonDefaultElementMetadata(
      ByteStringOutputStream stream,
      WindowedValue<T> data,
      BeamFnApi.Elements.ElementMetadata.Builder elementMetadataBuilder,
      byte[] metadataScratch)
      throws IOException {
    CausedByDrain causedByDrain = data.causedByDrain();
    ValueKind valueKind = data.getValueKind();
    @Nullable Context openTelemetryContext = data.getOpenTelemetryContext();
    boolean hasNonDefaultDrainOrKind =
        causedByDrain == CausedByDrain.CAUSED_BY_DRAIN || valueKind != ValueKind.INSERT;
    // Callers already verified hasNonDefaultElementMetadata(...), so if drain and valueKind are
    // both default, openTelemetryContext is guaranteed to carry a valid trace context.
    boolean hasValidTrace =
        !hasNonDefaultDrainOrKind
            || FullWindowedValueCoder.hasValidTraceContext(openTelemetryContext);
    if (!hasValidTrace) {
      byte @Nullable [] precomputed =
          NON_TRACED_METADATA_BYTES[nonTracedMetadataIndex(causedByDrain, valueKind)];
      if (precomputed != null) {
        stream.write(precomputed);
        return;
      }
    }
    // todo #33176 specify additional metadata in the future
    BeamFnApi.Elements.ElementMetadata additionalMetadata;
    try {
      if (causedByDrain == CausedByDrain.CAUSED_BY_DRAIN) {
        elementMetadataBuilder.setDrain(BeamFnApi.Elements.DrainMode.Enum.DRAINING);
      }
      if (valueKind != ValueKind.INSERT) {
        elementMetadataBuilder.setValueKind(WindmillValueKindHelper.toProto(valueKind));
      }
      if (hasValidTrace && openTelemetryContext != null) {
        // TODO replace with OpenTelemetryContextPropagator
        WindmillOpenTelemetryContextPropagator.set(openTelemetryContext, elementMetadataBuilder);
      }
      additionalMetadata = elementMetadataBuilder.buildPartial();
    } finally {
      elementMetadataBuilder.clear();
    }
    int serializedSize = additionalMetadata.getSerializedSize();
    if (serializedSize <= metadataScratch.length) {
      CodedOutputStream cos = CodedOutputStream.newInstance(metadataScratch, 0, serializedSize);
      additionalMetadata.writeTo(cos);
      cos.checkNoSpaceLeft();
      stream.write(metadataScratch, 0, serializedSize);
    } else {
      stream.write(additionalMetadata.toByteArray());
    }
  }

  static PaneInfo decodeMetadataPane(ByteString metadata) throws IOException {
    InputStream inStream = metadata.newInput();
    return PaneInfoCoder.INSTANCE.decode(inStream);
  }

  /**
   * Parses trailing {@link BeamFnApi.Elements.ElementMetadata} bytes from {@code metadata}.
   *
   * <p>Precondition: {@code metadataStream} must have been obtained from {@code
   * metadata.newInput()}, whose {@link InputStream#available()} contract returns the exact
   * remaining unread byte count across all protobuf {@link ByteString} implementations.
   */
  static BeamFnApi.Elements.ElementMetadata parseTrailingElementMetadata(
      ByteString metadata, InputStream metadataStream) throws IOException {
    int remaining = metadataStream.available();
    if (remaining == 0) {
      return BeamFnApi.Elements.ElementMetadata.getDefaultInstance();
    }
    // Slice the underlying ByteString rather than calling parseFrom(InputStream), which allocates a
    // 4 KB CodedInputStream read buffer on every call.
    return BeamFnApi.Elements.ElementMetadata.parseFrom(
        metadata.substring(metadata.size() - remaining));
  }

  static @Nullable Context extractOpenTelemetryContext(
      BeamFnApi.Elements.ElementMetadata elementMetadata) {
    if ((elementMetadata.hasTraceparent() && !elementMetadata.getTraceparent().isEmpty())
        || (elementMetadata.hasTracestate() && !elementMetadata.getTracestate().isEmpty())) {
      Context extracted = WindmillOpenTelemetryContextPropagator.read(elementMetadata);
      return extracted == Context.root() ? null : extracted;
    }
    return null;
  }

  static BeamFnApi.Elements.ElementMetadata decodeAdditionalMetadata(
      Coder<Collection<? extends BoundedWindow>> windowsCoder, ByteString metadata)
      throws IOException {
    InputStream inStream = metadata.newInput();
    PaneInfo paneInfo = PaneInfoCoder.INSTANCE.decode(inStream);
    if (!paneInfo.isElementMetadata()) {
      return BeamFnApi.Elements.ElementMetadata.getDefaultInstance();
    }
    windowsCoder.decode(inStream, Coder.Context.NESTED);
    return parseTrailingElementMetadata(metadata, inStream);
  }

  static Collection<? extends BoundedWindow> decodeMetadataWindows(
      Coder<Collection<? extends BoundedWindow>> windowsCoder, ByteString metadata)
      throws IOException {
    InputStream inStream = metadata.newInput();
    PaneInfo paneInfo = PaneInfoCoder.INSTANCE.decode(inStream);
    return windowsCoder.decode(
        inStream, paneInfo.isElementMetadata() ? Coder.Context.NESTED : Coder.Context.OUTER);
  }
}
