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
package org.apache.beam.sdk.coders;

import static com.google.common.base.Preconditions.checkState;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.CODER_DESC;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.IN_DESC;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.OUT_DESC;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.PACK_SUFFIX;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.ROW_TYPE;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.ROW_WIRE_CODEC;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.SCRATCH_POOL;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.SCRATCH_POOL_DESC;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.decodeField;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.emitFlush;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.emitPackCall;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.emitPackFieldValue;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.emitReadFieldValue;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.needsScratchForDecode;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.packField;
import static org.apache.beam.sdk.coders.RowCoderGeneratorUtils.pushInt;
import static org.apache.beam.sdk.util.ByteBuddyUtils.getClassLoadingStrategy;

import com.google.auto.value.AutoValue;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.asm.AsmVisitorWrapper;
import net.bytebuddy.description.modifier.Ownership;
import net.bytebuddy.description.modifier.Visibility;
import net.bytebuddy.dynamic.DynamicType;
import net.bytebuddy.dynamic.scaffold.InstrumentedType;
import net.bytebuddy.implementation.FixedValue;
import net.bytebuddy.implementation.Implementation;
import net.bytebuddy.implementation.bytecode.ByteCodeAppender;
import net.bytebuddy.jar.asm.ClassWriter;
import net.bytebuddy.jar.asm.Label;
import net.bytebuddy.jar.asm.MethodVisitor;
import net.bytebuddy.jar.asm.Opcodes;
import net.bytebuddy.matcher.ElementMatchers;
import org.apache.beam.sdk.annotations.Internal;
import org.apache.beam.sdk.coders.RowCoderGeneratorUtils.FieldKind;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.schemas.Schema.LogicalType;
import org.apache.beam.sdk.schemas.Schema.TypeName;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.logicaltypes.Date;
import org.apache.beam.sdk.schemas.logicaltypes.DateTime;
import org.apache.beam.sdk.schemas.logicaltypes.MicrosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.NanosDuration;
import org.apache.beam.sdk.schemas.logicaltypes.NanosInstant;
import org.apache.beam.sdk.schemas.logicaltypes.Time;
import org.apache.beam.sdk.schemas.logicaltypes.UuidLogicalType;
import org.apache.beam.sdk.schemas.utils.ByteBuddyUtils.InjectPackageStrategy;
import org.apache.beam.sdk.util.StringUtils;
import org.apache.beam.sdk.util.VarInt;
import org.apache.beam.sdk.util.common.ElementByteSizeObservableIterable;
import org.apache.beam.sdk.util.common.ElementByteSizeObserver;
import org.apache.beam.sdk.util.common.ReflectHelpers;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.RowWithStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Generates and caches a fast {@link Coder} for {@link Row} objects matching the {@code
 * beam:coder:row:v1} wire format for a specific {@link Schema}.
 *
 * <p>For schemas with {@code 1 <= fieldCount <= 64}, emits a straight-line unrolled {@link
 * RowFieldCodec} via ByteBuddy so the JVM sees monomorphic field reads/writes with no per-field
 * switch dispatch or branch misprediction. For wider schemas ({@code 65 <= fieldCount <= 1024}),
 * emits chunked 32-field static helper methods on a single generated {@link RowFieldCodec} so every
 * method stays well below HotSpot C2's 8KB {@code HugeMethodLimit} while avoiding switch dispatch.
 * Schemas beyond {@code 1024} fields (or beyond the hard Metaspace budget) execute the shared
 * buffered fallback loop powered by {@link RowWireCodec}.
 */
@SuppressWarnings({
  "nullness", // TODO(https://github.com/apache/beam/issues/20497)
  "rawtypes"
})
public abstract class RowCoderGenerator {
  private static final Object[] EMPTY_VALUES = new Object[0];
  private static final int MAX_UNROLLED_FIELDS = 64;
  private static final int MAX_CHUNKED_FIELDS = 1024;
  private static final int CHUNK_SIZE = 32;
  // Weighted Metaspace budget: <= 64-field single-method shapes cost 1; wide chunked shapes cost
  // chunkCount (3..32) so wide generated classes cannot silently multiply Metaspace usage.
  private static final int MAX_GENERATED_FIELD_CODEC_WEIGHT = 512;

  private static final ByteBuddy BYTE_BUDDY = new ByteBuddy();

  // Bounded non-evicting cache so classes defined into RowCoderGenerator's ClassLoader never
  // thrash Metaspace; shapes beyond MAX_GENERATED_FIELD_CODEC_WEIGHT fall back cleanly to the
  // buffered switch loop.
  private static final ConcurrentHashMap<CodecShapeKey, RowFieldCodec> FIELD_CODEC_CACHE =
      new ConcurrentHashMap<>();
  private static final AtomicInteger GENERATED_FIELD_CODEC_WEIGHT = new AtomicInteger();

  /** Base class for unrolled and chunked stateless per-shape ByteBuddy row field codecs. */
  @Internal
  public abstract static class RowFieldCodec {
    public void encodeArrayNoNulls(
        Object[] values,
        OutputStream out,
        Coder[] coders,
        Coder[] elemCoders,
        boolean staticEncoding)
        throws IOException {
      throw new UnsupportedOperationException();
    }

    public void encodeArrayNullable(
        Object[] values, OutputStream out, Coder[] coders, Coder[] elemCoders) throws IOException {
      throw new UnsupportedOperationException();
    }

    public void encodeRowNoNulls(
        Row row, OutputStream out, Coder[] coders, Coder[] elemCoders, boolean staticEncoding)
        throws IOException {
      throw new UnsupportedOperationException();
    }

    public Object[] decodeNoNulls(InputStream in, Coder[] coders, Coder[] elemCoders)
        throws IOException {
      throw new UnsupportedOperationException();
    }

    public Object[] decodeNullable(
        InputStream in, Coder[] coders, Coder[] elemCoders, long nullMask, byte[] buf)
        throws IOException {
      throw new UnsupportedOperationException();
    }

    public int encodeArrayBody(
        Object[] values, OutputStream out, Coder[] coders, Coder[] elemCoders, byte[] buf, int pos)
        throws IOException {
      throw new UnsupportedOperationException();
    }

    public boolean supportsRowBody() {
      return false;
    }

    public boolean supportsNullableWideDecode() {
      return false;
    }

    public int encodeRowBody(
        Row row, OutputStream out, Coder[] coders, Coder[] elemCoders, byte[] buf, int pos)
        throws IOException {
      throw new UnsupportedOperationException();
    }

    public Object[] decodeNoNullsWide(
        InputStream in, Coder[] coders, Coder[] elemCoders, byte[] buf) throws IOException {
      throw new UnsupportedOperationException();
    }

    public Object[] decodeNullableWide(
        InputStream in,
        Coder[] coders,
        Coder[] elemCoders,
        byte[] nullBytes,
        int nullByteLen,
        byte[] buf)
        throws IOException {
      throw new UnsupportedOperationException();
    }
  }

  @AutoValue
  abstract static class CodecShapeKey {
    abstract ImmutableList<FieldKind> getFieldKinds();

    @SuppressWarnings("mutable")
    abstract int[] getEncodingPosToIndex();

    abstract boolean getIncludeNullableDecode();

    abstract boolean getIncludeRowBody();

    static CodecShapeKey create(
        FieldKind[] fieldKinds,
        int[] encodingPosToIndex,
        boolean includeNullableDecode,
        boolean includeRowBody) {
      return new AutoValue_RowCoderGenerator_CodecShapeKey(
          ImmutableList.copyOf(fieldKinds),
          encodingPosToIndex,
          includeNullableDecode,
          includeRowBody);
    }
  }

  static class WithStackTrace<T> {
    private final T value;
    private final String stackTrace;

    public WithStackTrace(T value, String stackTrace) {
      this.value = value;
      this.stackTrace = stackTrace;
    }

    public T getValue() {
      return value;
    }

    public String getStackTrace() {
      return stackTrace;
    }
  }

  // Cache for Coder instances that are already constructed.
  @GuardedBy("cacheLock")
  private static final Map<UUID, WithStackTrace<Coder<Row>>> GENERATED_CODERS = Maps.newHashMap();

  @GuardedBy("cacheLock")
  private static final Map<UUID, WithStackTrace<int[]>> REALIZED_DIRECT_CODERS = Maps.newHashMap();

  @GuardedBy("cacheLock")
  private static final Map<UUID, WithStackTrace<Map<String, Integer>>> ENCODING_POSITION_OVERRIDES =
      Maps.newHashMap();

  private static final Object cacheLock = new Object();

  private static final Logger LOG = LoggerFactory.getLogger(RowCoderGenerator.class);

  private static String getStackTrace() {
    return StringUtils.arrayToNewlines(Thread.currentThread().getStackTrace(), 10);
  }

  /** Returns whether explicit encoding positions have been registered for the given schema UUID. */
  @Internal
  public static boolean hasEncodingPositionOverride(@Nullable UUID uuid) {
    if (uuid == null) {
      return false;
    }
    synchronized (cacheLock) {
      return ENCODING_POSITION_OVERRIDES.containsKey(uuid);
    }
  }

  /** Snapshot of resolved encoding positions for coordinating direct coder generation. */
  @Internal
  public static final class EncodingPositionSnapshot {
    final UUID uuid;
    final int[] encodingPosToRowIndex;
    final boolean alreadyCommitted;
    final @Nullable WithStackTrace<Map<String, Integer>> observedOverride;

    EncodingPositionSnapshot(
        UUID uuid,
        int[] encodingPosToRowIndex,
        boolean alreadyCommitted,
        @Nullable WithStackTrace<Map<String, Integer>> observedOverride) {
      this.uuid = uuid;
      this.encodingPosToRowIndex = encodingPosToRowIndex;
      this.alreadyCommitted = alreadyCommitted;
      this.observedOverride = observedOverride;
    }

    public int[] getEncodingPosToRowIndex() {
      return encodingPosToRowIndex.clone();
    }
  }

  /**
   * Snapshots {@code encodingPosition -> rowFieldIndex} for {@code schema} under {@link #cacheLock}
   * so direct schema coder generation coordinates consistently with {@link #generate(Schema)} and
   * {@link #overrideEncodingPositions(UUID, Map)}.
   */
  @Internal
  public static EncodingPositionSnapshot snapshotEncodingPositions(Schema schema) {
    UUID uuid = Preconditions.checkNotNull(schema.getUUID());
    synchronized (cacheLock) {
      @Nullable WithStackTrace<int[]> existingDirect = REALIZED_DIRECT_CODERS.get(uuid);
      if (existingDirect != null) {
        return new EncodingPositionSnapshot(uuid, existingDirect.getValue(), true, null);
      }
      @Nullable WithStackTrace<Coder<Row>> existingRowCoder = GENERATED_CODERS.get(uuid);
      if (existingRowCoder != null && existingRowCoder.getValue() instanceof GeneratedRowCoder) {
        return new EncodingPositionSnapshot(
            uuid, ((GeneratedRowCoder) existingRowCoder.getValue()).encodingPosToIndex, true, null);
      }
      @Nullable
      WithStackTrace<Map<String, Integer>> observedOverride = ENCODING_POSITION_OVERRIDES.get(uuid);
      int[] resolved = resolveEncodingPosToRowIndexLocked(schema, uuid);
      return new EncodingPositionSnapshot(uuid, resolved, false, observedOverride);
    }
  }

  /**
   * Atomically validates and commits resolved encoding positions for an outer direct coder and all
   * of its nested direct coders under {@link #cacheLock}. Returns {@code false} (without committing
   * any entry) if a concurrent override or coder creation established different positions for any
   * snapshot UUID, signaling the caller to re-snapshot and rebuild.
   */
  @Internal
  public static boolean commitDirectEncodingPositions(List<EncodingPositionSnapshot> snapshots) {
    synchronized (cacheLock) {
      Map<UUID, int[]> seenInBatch = Maps.newHashMapWithExpectedSize(snapshots.size());
      for (EncodingPositionSnapshot snapshot : snapshots) {
        UUID uuid = snapshot.uuid;
        int[] previousInBatch = seenInBatch.put(uuid, snapshot.encodingPosToRowIndex);
        if (previousInBatch != null
            && !Arrays.equals(previousInBatch, snapshot.encodingPosToRowIndex)) {
          return false;
        }
        @Nullable WithStackTrace<int[]> existingDirect = REALIZED_DIRECT_CODERS.get(uuid);
        if (existingDirect != null) {
          if (!Arrays.equals(existingDirect.getValue(), snapshot.encodingPosToRowIndex)) {
            return false;
          }
          continue;
        }
        @Nullable WithStackTrace<Coder<Row>> existingRowCoder = GENERATED_CODERS.get(uuid);
        if (existingRowCoder != null && existingRowCoder.getValue() instanceof GeneratedRowCoder) {
          int[] rowPositions = ((GeneratedRowCoder) existingRowCoder.getValue()).encodingPosToIndex;
          if (!Arrays.equals(rowPositions, snapshot.encodingPosToRowIndex)) {
            return false;
          }
          continue;
        }
        if (!snapshot.alreadyCommitted) {
          @Nullable
          WithStackTrace<Map<String, Integer>> currentOverride =
              ENCODING_POSITION_OVERRIDES.get(uuid);
          if (currentOverride != snapshot.observedOverride
              && !Objects.equals(
                  snapshot.observedOverride != null ? snapshot.observedOverride.getValue() : null,
                  currentOverride != null ? currentOverride.getValue() : null)) {
            return false;
          }
        }
      }

      String stackTrace = LOG.isDebugEnabled() ? getStackTrace() : "";
      for (EncodingPositionSnapshot snapshot : snapshots) {
        UUID uuid = snapshot.uuid;
        if (REALIZED_DIRECT_CODERS.containsKey(uuid)) {
          continue;
        }
        @Nullable WithStackTrace<Coder<Row>> existingRowCoder = GENERATED_CODERS.get(uuid);
        if (existingRowCoder != null && existingRowCoder.getValue() instanceof GeneratedRowCoder) {
          int[] rowPositions = ((GeneratedRowCoder) existingRowCoder.getValue()).encodingPosToIndex;
          REALIZED_DIRECT_CODERS.put(uuid, new WithStackTrace<>(rowPositions, stackTrace));
        } else {
          REALIZED_DIRECT_CODERS.put(
              uuid, new WithStackTrace<>(snapshot.encodingPosToRowIndex.clone(), stackTrace));
        }
      }
      return true;
    }
  }

  /**
   * Resolves the mapping {@code encodingPosition -> rowFieldIndex} for {@code schema}, honoring any
   * registered {@link #overrideEncodingPositions} entry for {@code schema.getUUID()}.
   */
  @Internal
  public static int[] resolveEncodingPosToRowIndex(Schema schema) {
    UUID uuid = Preconditions.checkNotNull(schema.getUUID());
    synchronized (cacheLock) {
      return resolveEncodingPosToRowIndexLocked(schema, uuid);
    }
  }

  @GuardedBy("cacheLock")
  private static int[] resolveEncodingPosToRowIndexLocked(Schema schema, UUID uuid) {
    int fieldCount = schema.getFieldCount();
    int[] encodingPosToRowIndex = new int[fieldCount];
    @Nullable
    WithStackTrace<Map<String, Integer>> existingEncodingPositions =
        ENCODING_POSITION_OVERRIDES.get(uuid);
    Map<String, Integer> encodingPositions =
        existingEncodingPositions == null
            ? schema.getEncodingPositions()
            : existingEncodingPositions.getValue();
    boolean identityPositions = true;
    for (int recordIndex = 0; recordIndex < fieldCount; ++recordIndex) {
      String name = schema.getField(recordIndex).getName();
      Integer pos = encodingPositions.get(name);
      Preconditions.checkState(
          pos != null, "Missing encoding position for field %s in schema %s", name, uuid);
      int encodingPosition = pos;
      encodingPosToRowIndex[encodingPosition] = recordIndex;
      if (encodingPosition != recordIndex) {
        identityPositions = false;
      }
    }
    if (!identityPositions) {
      Preconditions.checkState(
          fieldCount == Arrays.stream(encodingPosToRowIndex).distinct().count());
    }
    return encodingPosToRowIndex;
  }

  /**
   * Decodes the remainder of a {@code beam:coder:row:v1} stream after {@code streamFieldCount} has
   * already been consumed. Used by direct schema coders on schema-evolution fallback paths.
   */
  @Internal
  public static Row decodeAfterFieldCount(
      Coder<Row> delegateCoder, int streamFieldCount, InputStream inStream) throws IOException {
    if (!(delegateCoder instanceof GeneratedRowCoder)) {
      throw new CoderException("Unexpected delegate row coder type: " + delegateCoder);
    }
    int nullByteLen = RowWireCodec.readVarInt(inStream);
    return ((GeneratedRowCoder) delegateCoder)
        .decodeAfterNullByteLen(streamFieldCount, nullByteLen, inStream);
  }

  /**
   * Decodes the remainder of a {@code beam:coder:row:v1} stream after both {@code streamFieldCount}
   * and {@code nullByteLen} have already been consumed.
   */
  @Internal
  public static Row decodeAfterNullByteLen(
      Coder<Row> delegateCoder, int streamFieldCount, int nullByteLen, InputStream inStream)
      throws IOException {
    if (!(delegateCoder instanceof GeneratedRowCoder)) {
      throw new CoderException("Unexpected delegate row coder type: " + delegateCoder);
    }
    return ((GeneratedRowCoder) delegateCoder)
        .decodeAfterNullByteLen(streamFieldCount, nullByteLen, inStream);
  }

  public static void overrideEncodingPositions(UUID uuid, Map<String, Integer> encodingPositions) {
    final String stackTrace = getStackTrace();
    synchronized (cacheLock) {
      @Nullable
      WithStackTrace<Map<String, Integer>> previousEncodingPositions =
          ENCODING_POSITION_OVERRIDES.put(
              uuid, new WithStackTrace<>(encodingPositions, stackTrace));
      @Nullable WithStackTrace<?> existingCoder = GENERATED_CODERS.get(uuid);
      if (existingCoder == null) {
        existingCoder = REALIZED_DIRECT_CODERS.get(uuid);
      }
      if (previousEncodingPositions == null) {
        if (existingCoder != null) {
          LOG.error(
              "Received encoding positions for uuid {} too late after creating RowCoder. Created: {}\n Override: {}",
              uuid,
              existingCoder.getStackTrace(),
              stackTrace);
        } else {
          LOG.info("Received encoding positions {} for uuid {}.", encodingPositions, uuid);
        }
      } else if (!previousEncodingPositions.getValue().equals(encodingPositions)) {
        if (existingCoder == null) {
          LOG.error(
              "Received differing encoding positions for uuid {} before coder creation. Was {} at {}\n Now {} at {}",
              uuid,
              previousEncodingPositions.getValue(),
              encodingPositions,
              previousEncodingPositions.getStackTrace(),
              stackTrace);
        } else {
          LOG.error(
              "Received differing encoding positions for uuid {} after coder creation at {}\n. "
                  + "Was {} at {}\n Now {} at {}\n",
              uuid,
              existingCoder.getStackTrace(),
              previousEncodingPositions.getValue(),
              encodingPositions,
              previousEncodingPositions.getStackTrace(),
              stackTrace);
        }
      }
    }
  }

  @VisibleForTesting
  static void clearRowCoderCache() {
    synchronized (cacheLock) {
      GENERATED_CODERS.clear();
      REALIZED_DIRECT_CODERS.clear();
    }
  }

  @GuardedBy("cacheLock")
  private static boolean canUseDirectRowEncodingLocked(@Nullable Schema rowSchema) {
    if (rowSchema == null) {
      return false;
    }
    if (rowSchema.isEncodingPositionsOverridden() || rowSchema.isStaticEncoding()) {
      return false;
    }
    UUID id = rowSchema.getUUID();
    if (id == null) {
      return true;
    }
    return !ENCODING_POSITION_OVERRIDES.containsKey(id);
  }

  public static Coder<Row> generate(Schema schema) {
    UUID uuid = Preconditions.checkNotNull(schema.getUUID());
    while (true) {
      @Nullable WithStackTrace<Map<String, Integer>> observedOverride;
      int fieldCount;
      int[] encodingPosToRowIndex;
      boolean identityPositions;
      boolean hasNullableFields;
      Coder[] componentCoders;
      Coder[] elemCoders;
      boolean hasRowList;
      FieldKind[] fieldKinds;
      long fixedPayloadSize;

      // Avoid using computeIfAbsent which may cause issues with nested schemas.
      @Nullable WithStackTrace<int[]> realizedDirect;
      synchronized (cacheLock) {
        @Nullable WithStackTrace<Coder<Row>> existingRowCoder = GENERATED_CODERS.get(uuid);
        if (existingRowCoder != null) {
          return existingRowCoder.getValue();
        }

        realizedDirect = REALIZED_DIRECT_CODERS.get(uuid);
        observedOverride = realizedDirect == null ? ENCODING_POSITION_OVERRIDES.get(uuid) : null;
        fieldCount = schema.getFieldCount();
        encodingPosToRowIndex =
            realizedDirect != null
                ? realizedDirect.getValue()
                : resolveEncodingPosToRowIndexLocked(schema, uuid);
        identityPositions = true;
        for (int i = 0; i < fieldCount; i++) {
          if (encodingPosToRowIndex[i] != i) {
            identityPositions = false;
            break;
          }
        }

        hasNullableFields = schema.hasNullableFields();
        componentCoders = new Coder[fieldCount];
        elemCoders = new Coder[fieldCount];
        hasRowList = false;
        fieldKinds = new FieldKind[fieldCount];
        fixedPayloadSize = hasNullableFields ? -1L : 0L;

        for (int i = 0; i < fieldCount; ++i) {
          int rowIndex = encodingPosToRowIndex[i];
          FieldType fieldType = schema.getField(rowIndex).getType();
          FieldKind kind = fieldKindForFieldTypeLocked(fieldType);
          fieldKinds[i] = kind;
          if (kind == FieldKind.ROW) {
            Schema nestedRowSchema = fieldType.getRowSchema();
            if (nestedRowSchema != null && nestedRowSchema.getUUID() != null) {
              componentCoders[i] = generate(nestedRowSchema);
            } else {
              // Preserve SchemaCoder.of() behavior of cloning & assigning UUIDs to nested schemas.
              componentCoders[i] = SchemaCoder.coderForFieldType(fieldType.withNullable(false));
            }
          } else {
            // Nulls are handled by RowCoderGenerator's null bitmap, so use withNullable(false).
            componentCoders[i] = SchemaCoder.coderForFieldType(fieldType.withNullable(false));
            if (kind == FieldKind.ROW_LIST) {
              Schema elemRowSchema = fieldType.getCollectionElementType().getRowSchema();
              if (elemRowSchema != null && elemRowSchema.getUUID() != null) {
                elemCoders[i] = generate(elemRowSchema);
                hasRowList = true;
              } else {
                fieldKinds[i] = FieldKind.OTHER;
              }
            }
          }

          if (fixedPayloadSize >= 0L) {
            int fixed = kind.fixedByteSize;
            if (fixed >= 0) {
              fixedPayloadSize += fixed;
            } else {
              fixedPayloadSize = -1L;
            }
          }
        }
      }

      // Generate or look up the stateless ByteBuddy RowFieldCodec outside cacheLock so concurrent
      // callers (and cache hits in GENERATED_CODERS) are never blocked during COMPUTE_FRAMES.
      @Nullable RowFieldCodec fieldCodec = null;
      if (fieldCount >= 1 && fieldCount <= MAX_CHUNKED_FIELDS) {
        boolean includeNullableDecode = fieldCount <= MAX_UNROLLED_FIELDS || hasNullableFields;
        boolean includeRowBody =
            fieldCount <= MAX_UNROLLED_FIELDS || !hasNullableFields || schema.isStaticEncoding();
        fieldCodec =
            getOrGenerateFieldCodec(
                fieldKinds, encodingPosToRowIndex, includeNullableDecode, includeRowBody);
      }

      Coder<Row> rowCoder =
          new GeneratedRowCoder(
              schema,
              componentCoders,
              hasRowList ? elemCoders : null,
              fieldKinds,
              encodingPosToRowIndex,
              hasNullableFields,
              identityPositions,
              fixedPayloadSize,
              fieldCodec);

      synchronized (cacheLock) {
        @Nullable WithStackTrace<Coder<Row>> existingRowCoder = GENERATED_CODERS.get(uuid);
        if (existingRowCoder != null) {
          return existingRowCoder.getValue();
        }
        // If a direct coder or overrideEncodingPositions(uuid, ...) arrived while generating
        // bytecode outside cacheLock, rebuild with the committed/new encoding positions instead
        // of caching a stale coder.
        if (realizedDirect == null) {
          @Nullable WithStackTrace<int[]> currentDirect = REALIZED_DIRECT_CODERS.get(uuid);
          if (currentDirect != null) {
            if (!Arrays.equals(currentDirect.getValue(), encodingPosToRowIndex)) {
              continue;
            }
          } else {
            @Nullable
            WithStackTrace<Map<String, Integer>> currentOverride =
                ENCODING_POSITION_OVERRIDES.get(uuid);
            if (currentOverride != observedOverride
                && !Objects.equals(
                    observedOverride != null ? observedOverride.getValue() : null,
                    currentOverride != null ? currentOverride.getValue() : null)) {
              continue;
            }
          }
        }
        String stackTrace = LOG.isDebugEnabled() ? getStackTrace() : "";
        GENERATED_CODERS.put(uuid, new WithStackTrace<>(rowCoder, stackTrace));
        if (LOG.isDebugEnabled()) {
          LOG.debug("Created row coder for uuid {} at {}", uuid, stackTrace);
        }
        return rowCoder;
      }
    }
  }

  @GuardedBy("cacheLock")
  private static FieldKind fieldKindForFieldTypeLocked(FieldType fieldType) {
    TypeName typeName = fieldType.getTypeName();
    switch (typeName) {
      case BYTE:
        return FieldKind.BYTE;
      case INT16:
        return FieldKind.INT16;
      case INT32:
        return FieldKind.INT32;
      case INT64:
        return FieldKind.INT64;
      case FLOAT:
        return FieldKind.FLOAT;
      case DOUBLE:
        return FieldKind.DOUBLE;
      case BOOLEAN:
        return FieldKind.BOOLEAN;
      case DATETIME:
        return FieldKind.DATETIME;
      case STRING:
        return FieldKind.STRING;
      case BYTES:
        return FieldKind.BYTES;
      case ROW:
        return FieldKind.ROW;
      case DECIMAL:
        return FieldKind.DECIMAL;
      case LOGICAL_TYPE:
        LogicalType<?, ?> logicalType = fieldType.getLogicalType();
        if (logicalType == null) {
          return FieldKind.OTHER;
        }
        Class<?> clazz = logicalType.getClass();
        if (clazz == Date.class) {
          return FieldKind.DATE;
        }
        if (clazz == Time.class) {
          return FieldKind.TIME;
        }
        if (clazz == DateTime.class && canUseDirectRowEncodingLocked(DateTime.DATETIME_SCHEMA)) {
          Object arg = logicalType.getArgument();
          if (!(arg instanceof Integer) || (Integer) arg == 9) {
            return FieldKind.LOCAL_DATETIME;
          }
        }
        if (clazz == UuidLogicalType.class
            && canUseDirectRowEncodingLocked(UuidLogicalType.UUID_SCHEMA)) {
          return FieldKind.UUID;
        }
        if (clazz == MicrosInstant.class
            && canUseDirectRowEncodingLocked(logicalType.getBaseType().getRowSchema())) {
          return FieldKind.MICROS_INSTANT;
        }
        if (clazz == NanosInstant.class
            && canUseDirectRowEncodingLocked(logicalType.getBaseType().getRowSchema())) {
          return FieldKind.NANOS_INSTANT;
        }
        if (clazz == NanosDuration.class
            && canUseDirectRowEncodingLocked(logicalType.getBaseType().getRowSchema())) {
          return FieldKind.NANOS_DURATION;
        }
        return FieldKind.OTHER;
      case ARRAY:
      case ITERABLE:
        FieldType elemType = fieldType.getCollectionElementType();
        if (elemType == null || elemType.getNullable()) {
          return FieldKind.OTHER;
        }
        switch (elemType.getTypeName()) {
          case STRING:
            return FieldKind.STRING_LIST;
          case INT32:
            return FieldKind.INT32_LIST;
          case INT64:
            return FieldKind.INT64_LIST;
          case DOUBLE:
            return FieldKind.DOUBLE_LIST;
          case ROW:
            return elemType.getRowSchema() != null ? FieldKind.ROW_LIST : FieldKind.OTHER;
          default:
            return FieldKind.OTHER;
        }
      case MAP:
        FieldType keyType = fieldType.getMapKeyType();
        FieldType valueType = fieldType.getMapValueType();
        if (keyType == null
            || valueType == null
            || keyType.getNullable()
            || valueType.getNullable()
            || keyType.getTypeName() != TypeName.STRING) {
          return FieldKind.OTHER;
        }
        switch (valueType.getTypeName()) {
          case INT64:
            return FieldKind.STRING_LONG_MAP;
          case STRING:
            return FieldKind.STRING_STRING_MAP;
          case INT32:
            return FieldKind.STRING_INT_MAP;
          case DOUBLE:
            return FieldKind.STRING_DOUBLE_MAP;
          default:
            return FieldKind.OTHER;
        }
      default:
        return FieldKind.OTHER;
    }
  }

  private static @Nullable RowFieldCodec getOrGenerateFieldCodec(
      FieldKind[] fieldKinds,
      int[] encodingPosToRowIndex,
      boolean includeNullableDecode,
      boolean includeRowBody) {
    CodecShapeKey key =
        CodecShapeKey.create(
            fieldKinds, encodingPosToRowIndex, includeNullableDecode, includeRowBody);
    RowFieldCodec cached = FIELD_CODEC_CACHE.get(key);
    if (cached != null) {
      return cached;
    }
    int weight =
        fieldKinds.length <= MAX_UNROLLED_FIELDS
            ? 1
            : (fieldKinds.length + CHUNK_SIZE - 1) / CHUNK_SIZE;
    if (GENERATED_FIELD_CODEC_WEIGHT.get() + weight > MAX_GENERATED_FIELD_CODEC_WEIGHT) {
      return null;
    }
    return FIELD_CODEC_CACHE.computeIfAbsent(
        key,
        k -> {
          if (GENERATED_FIELD_CODEC_WEIGHT.addAndGet(weight) > MAX_GENERATED_FIELD_CODEC_WEIGHT) {
            GENERATED_FIELD_CODEC_WEIGHT.addAndGet(-weight);
            return null;
          }
          try {
            return generateFieldCodec(
                fieldKinds,
                k.getEncodingPosToIndex(),
                k.getIncludeNullableDecode(),
                k.getIncludeRowBody());
          } catch (Exception | LinkageError e) {
            GENERATED_FIELD_CODEC_WEIGHT.addAndGet(-weight);
            LOG.warn("Falling back to interpreted RowFieldCodec due to generation failure", e);
            return null;
          }
        });
  }

  @Internal
  @VisibleForTesting
  public static boolean hasGeneratedFieldCodec(Coder<Row> coder) {
    return (coder instanceof GeneratedRowCoder) && ((GeneratedRowCoder) coder).fieldCodec != null;
  }

  private static RowFieldCodec generateFieldCodec(
      FieldKind[] fieldKinds,
      int[] encodingPosToIndex,
      boolean includeNullableDecode,
      boolean includeRowBody)
      throws Exception {
    if (fieldKinds.length > MAX_UNROLLED_FIELDS) {
      return generateChunkedFieldCodec(
          fieldKinds, encodingPosToIndex, includeNullableDecode, includeRowBody);
    }
    DynamicType.Builder<RowFieldCodec> builder =
        BYTE_BUDDY
            .with(new InjectPackageStrategy(RowCoderGenerator.class))
            .subclass(RowFieldCodec.class)
            .method(ElementMatchers.named("encodeArrayNoNulls"))
            .intercept(
                new EncodeFieldsImpl(fieldKinds, encodingPosToIndex, SourceKind.ARRAY, false))
            .method(ElementMatchers.named("encodeArrayNullable"))
            .intercept(new EncodeFieldsImpl(fieldKinds, encodingPosToIndex, SourceKind.ARRAY, true))
            .method(ElementMatchers.named("encodeRowNoNulls"))
            .intercept(new EncodeFieldsImpl(fieldKinds, encodingPosToIndex, SourceKind.ROW, false))
            .method(ElementMatchers.named("decodeNoNulls"))
            .intercept(new DecodeImpl(fieldKinds, encodingPosToIndex, false))
            .method(ElementMatchers.named("decodeNullable"))
            .intercept(new DecodeImpl(fieldKinds, encodingPosToIndex, true));

    return builder
        .visit(new AsmVisitorWrapper.ForDeclaredMethods().writerFlags(ClassWriter.COMPUTE_FRAMES))
        .make()
        .load(
            ReflectHelpers.findClassLoader(RowCoderGenerator.class.getClassLoader()),
            getClassLoadingStrategy(RowCoderGenerator.class))
        .getLoaded()
        .getDeclaredConstructor()
        .newInstance();
  }

  private static RowFieldCodec generateChunkedFieldCodec(
      FieldKind[] fieldKinds,
      int[] encodingPosToIndex,
      boolean includeNullableDecode,
      boolean includeRowBody)
      throws Exception {
    int count = fieldKinds.length;
    int chunkCount = (count + CHUNK_SIZE - 1) / CHUNK_SIZE;
    DynamicType.Builder<RowFieldCodec> builder =
        BYTE_BUDDY
            .with(new InjectPackageStrategy(RowCoderGenerator.class))
            .subclass(RowFieldCodec.class);

    for (int c = 0; c < chunkCount; c++) {
      int start = c * CHUNK_SIZE;
      int end = Math.min(start + CHUNK_SIZE, count);
      // Parameter order puts hot locals (src=0, buf=1, pos=2, out=3) in 1-byte opcode slots.
      builder =
          builder
              .defineMethod("encArrC" + c, int.class, Visibility.PRIVATE, Ownership.STATIC)
              .withParameters(
                  Object[].class,
                  byte[].class,
                  int.class,
                  OutputStream.class,
                  Coder[].class,
                  Coder[].class)
              .throwing(IOException.class)
              .intercept(
                  new EncodeChunkImpl(fieldKinds, encodingPosToIndex, start, end, SourceKind.ARRAY))
              .defineMethod("decNoNullC" + c, void.class, Visibility.PRIVATE, Ownership.STATIC)
              .withParameters(
                  Object[].class, InputStream.class, Coder[].class, Coder[].class, byte[].class)
              .throwing(IOException.class)
              .intercept(new DecodeChunkImpl(fieldKinds, encodingPosToIndex, start, end, false));
      if (includeRowBody) {
        builder =
            builder
                .defineMethod("encRowC" + c, int.class, Visibility.PRIVATE, Ownership.STATIC)
                .withParameters(
                    Row.class,
                    byte[].class,
                    int.class,
                    OutputStream.class,
                    Coder[].class,
                    Coder[].class)
                .throwing(IOException.class)
                .intercept(
                    new EncodeChunkImpl(
                        fieldKinds, encodingPosToIndex, start, end, SourceKind.ROW));
      }
      if (includeNullableDecode) {
        builder =
            builder
                .defineMethod("decNullC" + c, void.class, Visibility.PRIVATE, Ownership.STATIC)
                .withParameters(
                    Object[].class,
                    InputStream.class,
                    Coder[].class,
                    Coder[].class,
                    byte[].class,
                    int.class)
                .throwing(IOException.class)
                .intercept(new DecodeChunkImpl(fieldKinds, encodingPosToIndex, start, end, true));
      }
    }

    builder =
        builder
            .method(ElementMatchers.named("encodeArrayBody"))
            .intercept(new ChunkedEncodeDispatchImpl(chunkCount, SourceKind.ARRAY))
            .method(ElementMatchers.named("decodeNoNullsWide"))
            .intercept(new ChunkedDecodeDispatchImpl(count, chunkCount, false));
    if (includeRowBody) {
      builder =
          builder
              .method(ElementMatchers.named("supportsRowBody"))
              .intercept(FixedValue.value(true))
              .method(ElementMatchers.named("encodeRowBody"))
              .intercept(new ChunkedEncodeDispatchImpl(chunkCount, SourceKind.ROW));
    }
    if (includeNullableDecode) {
      builder =
          builder
              .method(ElementMatchers.named("supportsNullableWideDecode"))
              .intercept(FixedValue.value(true))
              .method(ElementMatchers.named("decodeNullableWide"))
              .intercept(new ChunkedDecodeDispatchImpl(count, chunkCount, true));
    }

    return builder
        .visit(new AsmVisitorWrapper.ForDeclaredMethods().writerFlags(ClassWriter.COMPUTE_FRAMES))
        .make()
        .load(
            ReflectHelpers.findClassLoader(RowCoderGenerator.class.getClassLoader()),
            getClassLoadingStrategy(RowCoderGenerator.class))
        .getLoaded()
        .getDeclaredConstructor()
        .newInstance();
  }

  private enum SourceKind {
    ARRAY,
    ROW
  }

  private static final class EncodeFieldsImpl implements Implementation {
    private final FieldKind[] fieldKinds;
    private final int[] encodingPosToIndex;
    private final SourceKind sourceKind;
    private final boolean emitNullableHeader;

    EncodeFieldsImpl(
        FieldKind[] fieldKinds,
        int[] encodingPosToIndex,
        SourceKind sourceKind,
        boolean emitNullableHeader) {
      this.fieldKinds = fieldKinds;
      this.encodingPosToIndex = encodingPosToIndex;
      this.sourceKind = sourceKind;
      this.emitNullableHeader = emitNullableHeader;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    private void emitLoadField(MethodVisitor mv, int rowIndex) {
      mv.visitVarInsn(Opcodes.ALOAD, 1);
      pushInt(mv, rowIndex);
      switch (sourceKind) {
        case ARRAY:
          mv.visitInsn(Opcodes.AALOAD);
          break;
        case ROW:
          mv.visitMethodInsn(
              Opcodes.INVOKEVIRTUAL, ROW_TYPE, "getValue", "(I)Ljava/lang/Object;", false);
          break;
      }
    }

    @Override
    public ByteCodeAppender appender(Target target) {
      return (mv, context, instrumentedMethod) -> {
        int count = fieldKinds.length;
        // NoNulls:  0=this, 1=src, 2=out, 3=coders, 4=elemCoders, 5=staticEncoding, 6=fv, 7=pool,
        //           8=buf, 9=pos, 10=ex
        // Nullable: 0=this, 1=src, 2=out, 3=coders, 4=elemCoders, 5=fv, 6..7=nullMask, 8=pool,
        //           9=buf, 10=pos, 11=ex
        int fvLocal = emitNullableHeader ? 5 : 6;
        int poolLocal = emitNullableHeader ? 8 : 7;
        int bufLocal = poolLocal + 1;
        int posLocal = bufLocal + 1;
        int exLocal = posLocal + 1;

        Label tryStart = new Label();
        Label tryEnd = new Label();
        Label catchHandler = new Label();
        mv.visitTryCatchBlock(tryStart, tryEnd, catchHandler, null);

        if (emitNullableHeader) {
          mv.visitInsn(Opcodes.LCONST_0);
          mv.visitVarInsn(Opcodes.LSTORE, 6);
          for (int pos = 0; pos < count; pos++) {
            Label notNull = new Label();
            emitLoadField(mv, encodingPosToIndex[pos]);
            mv.visitJumpInsn(Opcodes.IFNONNULL, notNull);
            mv.visitVarInsn(Opcodes.LLOAD, 6);
            mv.visitLdcInsn(1L << pos);
            mv.visitInsn(Opcodes.LOR);
            mv.visitVarInsn(Opcodes.LSTORE, 6);
            mv.visitLabel(notNull);
          }
        }

        // Check out a dedicated scratch buffer from the thread-local pool so re-entrant getters,
        // custom Row implementations, or nested coders can never alias this active buffer.
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "scratchPool", "()" + SCRATCH_POOL_DESC, false);
        mv.visitVarInsn(Opcodes.ASTORE, poolLocal);
        mv.visitVarInsn(Opcodes.ALOAD, poolLocal);
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, SCRATCH_POOL, "acquire", "()[B", false);
        mv.visitVarInsn(Opcodes.ASTORE, bufLocal);

        mv.visitLabel(tryStart);
        mv.visitInsn(Opcodes.ICONST_0);
        mv.visitVarInsn(Opcodes.ISTORE, posLocal);

        if (emitNullableHeader) {
          pushInt(mv, count);
          mv.visitVarInsn(Opcodes.LLOAD, 6);
          emitPackCall(mv, "packHeader", "(IJ" + PACK_SUFFIX, bufLocal, posLocal, 2);
        } else {
          Label skipHeader = new Label();
          mv.visitVarInsn(Opcodes.ILOAD, 5);
          mv.visitJumpInsn(Opcodes.IFNE, skipHeader);
          pushInt(mv, count);
          mv.visitInsn(Opcodes.LCONST_0);
          emitPackCall(mv, "packHeader", "(IJ" + PACK_SUFFIX, bufLocal, posLocal, 2);
          mv.visitLabel(skipHeader);
        }

        for (int pos = 0; pos < count; pos++) {
          Label skip = new Label();
          emitLoadField(mv, encodingPosToIndex[pos]);
          mv.visitVarInsn(Opcodes.ASTORE, fvLocal);
          mv.visitVarInsn(Opcodes.ALOAD, fvLocal);
          mv.visitJumpInsn(Opcodes.IFNULL, skip);
          emitPackFieldValue(mv, fieldKinds[pos], pos, fvLocal, 2, 3, 4, bufLocal, posLocal);
          mv.visitLabel(skip);
        }
        emitFlush(mv, bufLocal, posLocal, 2);
        mv.visitLabel(tryEnd);

        mv.visitVarInsn(Opcodes.ALOAD, poolLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, SCRATCH_POOL, "release", "([B)V", false);
        mv.visitInsn(Opcodes.RETURN);

        mv.visitLabel(catchHandler);
        mv.visitVarInsn(Opcodes.ASTORE, exLocal);
        mv.visitVarInsn(Opcodes.ALOAD, poolLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, SCRATCH_POOL, "release", "([B)V", false);
        mv.visitVarInsn(Opcodes.ALOAD, exLocal);
        mv.visitInsn(Opcodes.ATHROW);
        return new ByteCodeAppender.Size(8, exLocal + 1);
      };
    }
  }

  private static final class DecodeImpl implements Implementation {
    private final FieldKind[] fieldKinds;
    private final int[] encodingPosToIndex;
    private final boolean nullable;

    DecodeImpl(FieldKind[] fieldKinds, int[] encodingPosToIndex, boolean nullable) {
      this.fieldKinds = fieldKinds;
      this.encodingPosToIndex = encodingPosToIndex;
      this.nullable = nullable;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(Target target) {
      return (mv, context, instrumentedMethod) -> {
        int count = fieldKinds.length;
        // Nullable: 0=this, 1=in, 2=coders, 3=elemCoders, 4..5=nullMask, 6=buf (owned by caller),
        //           7=res
        // NoNulls:  0=this, 1=in, 2=coders, 3=elemCoders, 4=res, [5=pool, 6=buf, 7=ex]
        // Note: buf holds no live bytes across field boundaries, so nested sub-coder decodes cannot
        // observe or corrupt outer decode state (and ScratchPool gives nested decoders distinct
        // buffers anyway).
        if (nullable) {
          int bufLocal = 6;
          int resLocal = 7;
          pushInt(mv, count);
          mv.visitTypeInsn(Opcodes.ANEWARRAY, "java/lang/Object");
          mv.visitVarInsn(Opcodes.ASTORE, resLocal);
          for (int pos = 0; pos < count; pos++) {
            Label skip = new Label();
            mv.visitVarInsn(Opcodes.LLOAD, 4);
            mv.visitLdcInsn(1L << pos);
            mv.visitInsn(Opcodes.LAND);
            mv.visitInsn(Opcodes.LCONST_0);
            mv.visitInsn(Opcodes.LCMP);
            mv.visitJumpInsn(Opcodes.IFNE, skip);
            mv.visitVarInsn(Opcodes.ALOAD, resLocal);
            pushInt(mv, encodingPosToIndex[pos]);
            emitReadFieldValue(mv, fieldKinds[pos], pos, 1, 2, 3, bufLocal);
            mv.visitInsn(Opcodes.AASTORE);
            mv.visitLabel(skip);
          }
          mv.visitVarInsn(Opcodes.ALOAD, resLocal);
          mv.visitInsn(Opcodes.ARETURN);
          return new ByteCodeAppender.Size(6, resLocal + 1);
        }

        boolean needsScratch = needsScratchForDecode(fieldKinds);
        int resLocal = 4;
        if (!needsScratch) {
          pushInt(mv, count);
          mv.visitTypeInsn(Opcodes.ANEWARRAY, "java/lang/Object");
          mv.visitVarInsn(Opcodes.ASTORE, resLocal);
          for (int pos = 0; pos < count; pos++) {
            mv.visitVarInsn(Opcodes.ALOAD, resLocal);
            pushInt(mv, encodingPosToIndex[pos]);
            emitReadFieldValue(mv, fieldKinds[pos], pos, 1, 2, 3, -1);
            mv.visitInsn(Opcodes.AASTORE);
          }
          mv.visitVarInsn(Opcodes.ALOAD, resLocal);
          mv.visitInsn(Opcodes.ARETURN);
          return new ByteCodeAppender.Size(6, resLocal + 1);
        }

        int poolLocal = 5;
        int bufLocal = 6;
        int exLocal = 7;
        Label tryStart = new Label();
        Label tryEnd = new Label();
        Label catchHandler = new Label();
        mv.visitTryCatchBlock(tryStart, tryEnd, catchHandler, null);

        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "scratchPool", "()" + SCRATCH_POOL_DESC, false);
        mv.visitVarInsn(Opcodes.ASTORE, poolLocal);
        mv.visitVarInsn(Opcodes.ALOAD, poolLocal);
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, SCRATCH_POOL, "acquire", "()[B", false);
        mv.visitVarInsn(Opcodes.ASTORE, bufLocal);

        mv.visitLabel(tryStart);
        pushInt(mv, count);
        mv.visitTypeInsn(Opcodes.ANEWARRAY, "java/lang/Object");
        mv.visitVarInsn(Opcodes.ASTORE, resLocal);
        for (int pos = 0; pos < count; pos++) {
          mv.visitVarInsn(Opcodes.ALOAD, resLocal);
          pushInt(mv, encodingPosToIndex[pos]);
          emitReadFieldValue(mv, fieldKinds[pos], pos, 1, 2, 3, bufLocal);
          mv.visitInsn(Opcodes.AASTORE);
        }
        mv.visitLabel(tryEnd);

        mv.visitVarInsn(Opcodes.ALOAD, poolLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, SCRATCH_POOL, "release", "([B)V", false);
        mv.visitVarInsn(Opcodes.ALOAD, resLocal);
        mv.visitInsn(Opcodes.ARETURN);

        mv.visitLabel(catchHandler);
        mv.visitVarInsn(Opcodes.ASTORE, exLocal);
        mv.visitVarInsn(Opcodes.ALOAD, poolLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, SCRATCH_POOL, "release", "([B)V", false);
        mv.visitVarInsn(Opcodes.ALOAD, exLocal);
        mv.visitInsn(Opcodes.ATHROW);
        return new ByteCodeAppender.Size(6, exLocal + 1);
      };
    }
  }

  private static final class EncodeChunkImpl implements Implementation {
    private final FieldKind[] fieldKinds;
    private final int[] encodingPosToIndex;
    private final int start;
    private final int end;
    private final SourceKind sourceKind;

    EncodeChunkImpl(
        FieldKind[] fieldKinds,
        int[] encodingPosToIndex,
        int start,
        int end,
        SourceKind sourceKind) {
      this.fieldKinds = fieldKinds;
      this.encodingPosToIndex = encodingPosToIndex;
      this.start = start;
      this.end = end;
      this.sourceKind = sourceKind;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(Target target) {
      return (mv, context, instrumentedMethod) -> {
        // Static method slots: 0=src, 1=buf, 2=pos, 3=out, 4=coders, 5=elemCoders, 6=fv
        int fvLocal = 6;
        for (int pos = start; pos < end; pos++) {
          Label skip = new Label();
          mv.visitVarInsn(Opcodes.ALOAD, 0);
          pushInt(mv, encodingPosToIndex[pos]);
          switch (sourceKind) {
            case ARRAY:
              mv.visitInsn(Opcodes.AALOAD);
              break;
            case ROW:
              mv.visitMethodInsn(
                  Opcodes.INVOKEVIRTUAL, ROW_TYPE, "getValue", "(I)Ljava/lang/Object;", false);
              break;
          }
          mv.visitVarInsn(Opcodes.ASTORE, fvLocal);
          mv.visitVarInsn(Opcodes.ALOAD, fvLocal);
          mv.visitJumpInsn(Opcodes.IFNULL, skip);
          emitPackFieldValue(mv, fieldKinds[pos], pos, fvLocal, 3, 4, 5, 1, 2);
          mv.visitLabel(skip);
        }
        mv.visitVarInsn(Opcodes.ILOAD, 2);
        mv.visitInsn(Opcodes.IRETURN);
        return new ByteCodeAppender.Size(8, fvLocal + 1);
      };
    }
  }

  private static final class ChunkedEncodeDispatchImpl implements Implementation {
    private final int chunkCount;
    private final SourceKind sourceKind;

    ChunkedEncodeDispatchImpl(int chunkCount, SourceKind sourceKind) {
      this.chunkCount = chunkCount;
      this.sourceKind = sourceKind;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(Target target) {
      return (mv, context, instrumentedMethod) -> {
        String ownerInternal = target.getInstrumentedType().getInternalName();
        String prefix = sourceKind == SourceKind.ARRAY ? "encArrC" : "encRowC";
        String srcDesc =
            sourceKind == SourceKind.ARRAY ? "[Ljava/lang/Object;" : "L" + ROW_TYPE + ";";
        String chunkDesc =
            "(" + srcDesc + "[BI" + OUT_DESC + "[" + CODER_DESC + "[" + CODER_DESC + ")I";
        // Instance slots: 0=this, 1=src, 2=out, 3=coders, 4=elemCoders, 5=buf, 6=pos
        for (int c = 0; c < chunkCount; c++) {
          mv.visitVarInsn(Opcodes.ALOAD, 1);
          mv.visitVarInsn(Opcodes.ALOAD, 5);
          mv.visitVarInsn(Opcodes.ILOAD, 6);
          mv.visitVarInsn(Opcodes.ALOAD, 2);
          mv.visitVarInsn(Opcodes.ALOAD, 3);
          mv.visitVarInsn(Opcodes.ALOAD, 4);
          mv.visitMethodInsn(Opcodes.INVOKESTATIC, ownerInternal, prefix + c, chunkDesc, false);
          mv.visitVarInsn(Opcodes.ISTORE, 6);
        }
        mv.visitVarInsn(Opcodes.ILOAD, 6);
        mv.visitInsn(Opcodes.IRETURN);
        return new ByteCodeAppender.Size(6, 7);
      };
    }
  }

  private static final class DecodeChunkImpl implements Implementation {
    private final FieldKind[] fieldKinds;
    private final int[] encodingPosToIndex;
    private final int start;
    private final int end;
    private final boolean nullable;

    DecodeChunkImpl(
        FieldKind[] fieldKinds, int[] encodingPosToIndex, int start, int end, boolean nullable) {
      this.fieldKinds = fieldKinds;
      this.encodingPosToIndex = encodingPosToIndex;
      this.start = start;
      this.end = end;
      this.nullable = nullable;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(Target target) {
      return (mv, context, instrumentedMethod) -> {
        // Static slots: 0=res, 1=in, 2=coders, 3=elemCoders, 4=buf [, 5=chunkMask]
        if (nullable) {
          for (int pos = start; pos < end; pos++) {
            int bit = pos - start;
            Label skip = new Label();
            mv.visitVarInsn(Opcodes.ILOAD, 5);
            pushInt(mv, 1 << bit);
            mv.visitInsn(Opcodes.IAND);
            mv.visitJumpInsn(Opcodes.IFNE, skip);
            mv.visitVarInsn(Opcodes.ALOAD, 0);
            pushInt(mv, encodingPosToIndex[pos]);
            emitReadFieldValue(mv, fieldKinds[pos], pos, 1, 2, 3, 4);
            mv.visitInsn(Opcodes.AASTORE);
            mv.visitLabel(skip);
          }
          mv.visitInsn(Opcodes.RETURN);
          return new ByteCodeAppender.Size(6, 6);
        }

        for (int pos = start; pos < end; pos++) {
          mv.visitVarInsn(Opcodes.ALOAD, 0);
          pushInt(mv, encodingPosToIndex[pos]);
          emitReadFieldValue(mv, fieldKinds[pos], pos, 1, 2, 3, 4);
          mv.visitInsn(Opcodes.AASTORE);
        }
        mv.visitInsn(Opcodes.RETURN);
        return new ByteCodeAppender.Size(6, 5);
      };
    }
  }

  private static final class ChunkedDecodeDispatchImpl implements Implementation {
    private final int fieldCount;
    private final int chunkCount;
    private final boolean nullable;

    ChunkedDecodeDispatchImpl(int fieldCount, int chunkCount, boolean nullable) {
      this.fieldCount = fieldCount;
      this.chunkCount = chunkCount;
      this.nullable = nullable;
    }

    @Override
    public InstrumentedType prepare(InstrumentedType instrumentedType) {
      return instrumentedType;
    }

    @Override
    public ByteCodeAppender appender(Target target) {
      return (mv, context, instrumentedMethod) -> {
        String ownerInternal = target.getInstrumentedType().getInternalName();
        String noNullDesc =
            "([Ljava/lang/Object;" + IN_DESC + "[" + CODER_DESC + "[" + CODER_DESC + "[B)V";
        if (!nullable) {
          // Instance slots: 0=this, 1=in, 2=coders, 3=elemCoders, 4=buf, 5=res
          pushInt(mv, fieldCount);
          mv.visitTypeInsn(Opcodes.ANEWARRAY, "java/lang/Object");
          mv.visitVarInsn(Opcodes.ASTORE, 5);
          for (int c = 0; c < chunkCount; c++) {
            mv.visitVarInsn(Opcodes.ALOAD, 5);
            mv.visitVarInsn(Opcodes.ALOAD, 1);
            mv.visitVarInsn(Opcodes.ALOAD, 2);
            mv.visitVarInsn(Opcodes.ALOAD, 3);
            mv.visitVarInsn(Opcodes.ALOAD, 4);
            mv.visitMethodInsn(
                Opcodes.INVOKESTATIC, ownerInternal, "decNoNullC" + c, noNullDesc, false);
          }
          mv.visitVarInsn(Opcodes.ALOAD, 5);
          mv.visitInsn(Opcodes.ARETURN);
          return new ByteCodeAppender.Size(6, 6);
        }

        // Instance slots: 0=this, 1=in, 2=coders, 3=elemCoders, 4=nullBytes, 5=nullByteLen,
        //                 6=buf, 7=res, 8=chunkMask
        String nullDesc =
            "([Ljava/lang/Object;" + IN_DESC + "[" + CODER_DESC + "[" + CODER_DESC + "[BI)V";
        pushInt(mv, fieldCount);
        mv.visitTypeInsn(Opcodes.ANEWARRAY, "java/lang/Object");
        mv.visitVarInsn(Opcodes.ASTORE, 7);
        for (int c = 0; c < chunkCount; c++) {
          Label chunkHasNulls = new Label();
          Label nextChunk = new Label();
          mv.visitVarInsn(Opcodes.ALOAD, 4);
          mv.visitVarInsn(Opcodes.ILOAD, 5);
          pushInt(mv, c);
          mv.visitMethodInsn(
              Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "extractChunkNullMask32", "([BII)I", false);
          mv.visitVarInsn(Opcodes.ISTORE, 8);
          mv.visitVarInsn(Opcodes.ILOAD, 8);
          mv.visitJumpInsn(Opcodes.IFNE, chunkHasNulls);
          mv.visitVarInsn(Opcodes.ALOAD, 7);
          mv.visitVarInsn(Opcodes.ALOAD, 1);
          mv.visitVarInsn(Opcodes.ALOAD, 2);
          mv.visitVarInsn(Opcodes.ALOAD, 3);
          mv.visitVarInsn(Opcodes.ALOAD, 6);
          mv.visitMethodInsn(
              Opcodes.INVOKESTATIC, ownerInternal, "decNoNullC" + c, noNullDesc, false);
          mv.visitJumpInsn(Opcodes.GOTO, nextChunk);
          mv.visitLabel(chunkHasNulls);
          mv.visitVarInsn(Opcodes.ALOAD, 7);
          mv.visitVarInsn(Opcodes.ALOAD, 1);
          mv.visitVarInsn(Opcodes.ALOAD, 2);
          mv.visitVarInsn(Opcodes.ALOAD, 3);
          mv.visitVarInsn(Opcodes.ALOAD, 6);
          mv.visitVarInsn(Opcodes.ILOAD, 8);
          mv.visitMethodInsn(Opcodes.INVOKESTATIC, ownerInternal, "decNullC" + c, nullDesc, false);
          mv.visitLabel(nextChunk);
        }
        mv.visitVarInsn(Opcodes.ALOAD, 7);
        mv.visitInsn(Opcodes.ARETURN);
        return new ByteCodeAppender.Size(6, 9);
      };
    }
  }

  /**
   * Concrete, monomorphic {@link Coder} for {@link Row} keeping 100% bit-for-bit compatibility with
   * {@code beam:coder:row:v1}.
   */
  private static final class GeneratedRowCoder extends CustomCoder<Row> {
    private final Schema schema;
    private final Coder[] coders;
    private final @Nullable Coder[] elemCoders;
    private final FieldKind[] fieldKinds;
    private final int[] encodingPosToIndex;
    private final int fieldCount;
    private final boolean hasNullableFields;
    private final boolean identityPositions;
    private final boolean schemaStaticEncoding;
    // >= 0 iff !hasNullableFields and every field is a fixed-width primitive (payload size only,
    // excluding optional header bytes).
    private final long fixedPayloadSize;
    private final long defaultHeaderSize;
    // Transient: dynamically generated ByteBuddy subclass is not Serializable; readResolve
    // re-acquires the cached GeneratedRowCoder (including its fieldCodec) after deserialization.
    private transient @Nullable RowFieldCodec fieldCodec;
    private final transient boolean chunkedFieldCodec;
    private final boolean needsDecodeScratch;

    GeneratedRowCoder(
        Schema schema,
        Coder[] coders,
        @Nullable Coder[] elemCoders,
        FieldKind[] fieldKinds,
        int[] encodingPosToIndex,
        boolean hasNullableFields,
        boolean identityPositions,
        long fixedPayloadSize,
        @Nullable RowFieldCodec fieldCodec) {
      this.schema = schema;
      this.coders = coders;
      this.elemCoders = elemCoders;
      this.fieldKinds = fieldKinds;
      this.encodingPosToIndex = encodingPosToIndex;
      this.fieldCount = coders.length;
      this.hasNullableFields = hasNullableFields;
      this.identityPositions = identityPositions;
      this.schemaStaticEncoding = schema.isStaticEncoding();
      this.fixedPayloadSize = fixedPayloadSize;
      // Non-static non-null header: VarInt(fieldCount) + 1 byte (0x00 = empty null bitmap).
      this.defaultHeaderSize = VarInt.getLength(fieldCount) + 1L;
      this.fieldCodec = fieldCodec;
      this.chunkedFieldCodec = fieldCodec != null && this.fieldCount > MAX_UNROLLED_FIELDS;
      this.needsDecodeScratch = needsScratchForDecode(fieldKinds);
    }

    private Object readResolve() {
      return schema.getUUID() != null ? RowCoderGenerator.generate(schema) : this;
    }

    @Override
    public void encode(Row value, OutputStream outStream) throws IOException {
      if (value == null) {
        throw new CoderException("cannot encode a null Row");
      }
      int count = fieldCount;
      checkState(value.getFieldCount() == value.getSchema().getFieldCount());
      checkState(count == value.getFieldCount());

      boolean staticEncoding = value.getSchema().isStaticEncoding();
      if (!hasNullableFields) {
        encodeNonNullFields(value, outStream, staticEncoding);
        return;
      }

      if (staticEncoding) {
        // Static encoding emits neither field count nor null bitmap, so encode in a single pass.
        encodeNonNullFields(value, outStream, true);
        return;
      }

      RowFieldCodec codec = fieldCodec;
      boolean singleMethod = codec != null && !chunkedFieldCodec;
      if (value instanceof RowWithStorage) {
        Object[] arr = ((RowWithStorage) value).getRawArray();
        if (singleMethod) {
          codec.encodeArrayNullable(arr, outStream, coders, elemCoders);
        } else {
          encodeNullableArray(arr, outStream);
        }
        return;
      }

      Object[] extracted = new Object[count];
      for (int i = 0; i < count; i++) {
        extracted[i] = value.getValue(i);
      }
      if (singleMethod) {
        codec.encodeArrayNullable(extracted, outStream, coders, elemCoders);
      } else {
        encodeNullableArray(extracted, outStream);
      }
    }

    private void encodeNonNullFields(Row value, OutputStream out, boolean staticEncoding)
        throws IOException {
      int count = fieldCount;
      if (count == 0) {
        if (!staticEncoding) {
          RowWireCodec.writeHeader(0, 0L, out);
        }
        return;
      }
      RowFieldCodec codec = fieldCodec;
      boolean singleMethod = codec != null && !chunkedFieldCodec;
      Coder[] localCoders = coders;
      Coder[] localElemCoders = elemCoders;
      if (value instanceof RowWithStorage) {
        Object[] arr = ((RowWithStorage) value).getRawArray();
        if (singleMethod) {
          codec.encodeArrayNoNulls(arr, out, localCoders, localElemCoders, staticEncoding);
          return;
        }
        encodeNonNullArrayWide(arr, out, staticEncoding);
        return;
      }

      if (singleMethod) {
        codec.encodeRowNoNulls(value, out, localCoders, localElemCoders, staticEncoding);
        return;
      }
      RowWireCodec.ScratchPool pool = RowWireCodec.scratchPool();
      byte[] buf = pool.acquire();
      try {
        int bufPos = staticEncoding ? 0 : RowWireCodec.packHeader(count, 0L, buf, 0, out);
        if (codec != null && codec.supportsRowBody()) {
          bufPos = codec.encodeRowBody(value, out, localCoders, localElemCoders, buf, bufPos);
        } else {
          FieldKind[] kinds = fieldKinds;
          int[] map = encodingPosToIndex;
          for (int pos = 0; pos < count; pos++) {
            Object fv = value.getValue(identityPositions ? pos : map[pos]);
            if (fv != null) {
              bufPos =
                  packField(
                      kinds[pos],
                      localCoders[pos],
                      localElemCoders != null ? localElemCoders[pos] : null,
                      fv,
                      buf,
                      bufPos,
                      out);
            }
          }
        }
        RowWireCodec.flush(buf, bufPos, out);
      } finally {
        pool.release(buf);
      }
    }

    private void encodeNonNullArrayWide(Object[] arr, OutputStream out, boolean staticEncoding)
        throws IOException {
      int count = fieldCount;
      RowWireCodec.ScratchPool pool = RowWireCodec.scratchPool();
      byte[] buf = pool.acquire();
      try {
        int bufPos = staticEncoding ? 0 : RowWireCodec.packHeader(count, 0L, buf, 0, out);
        RowFieldCodec codec = fieldCodec;
        Coder[] localCoders = coders;
        Coder[] localElemCoders = elemCoders;
        if (codec != null && chunkedFieldCodec) {
          bufPos = codec.encodeArrayBody(arr, out, localCoders, localElemCoders, buf, bufPos);
        } else {
          FieldKind[] kinds = fieldKinds;
          int[] map = encodingPosToIndex;
          for (int pos = 0; pos < count; pos++) {
            Object fv = arr[identityPositions ? pos : map[pos]];
            if (fv != null) {
              bufPos =
                  packField(
                      kinds[pos],
                      localCoders[pos],
                      localElemCoders != null ? localElemCoders[pos] : null,
                      fv,
                      buf,
                      bufPos,
                      out);
            }
          }
        }
        RowWireCodec.flush(buf, bufPos, out);
      } finally {
        pool.release(buf);
      }
    }

    private void encodeNullableArray(Object[] arr, OutputStream out) throws IOException {
      int count = fieldCount;
      Coder[] localCoders = coders;
      Coder[] localElemCoders = elemCoders;
      RowWireCodec.ScratchPool pool = RowWireCodec.scratchPool();
      byte[] buf = pool.acquire();
      try {
        int bufPos = encodeNullableHeader(arr, count, buf, out);
        RowFieldCodec codec = fieldCodec;
        if (codec != null && chunkedFieldCodec) {
          bufPos = codec.encodeArrayBody(arr, out, localCoders, localElemCoders, buf, bufPos);
        } else {
          FieldKind[] kinds = fieldKinds;
          int[] map = encodingPosToIndex;
          for (int pos = 0; pos < count; pos++) {
            Object v = arr[identityPositions ? pos : map[pos]];
            if (v != null) {
              bufPos =
                  packField(
                      kinds[pos],
                      localCoders[pos],
                      localElemCoders != null ? localElemCoders[pos] : null,
                      v,
                      buf,
                      bufPos,
                      out);
            }
          }
        }
        RowWireCodec.flush(buf, bufPos, out);
      } finally {
        pool.release(buf);
      }
    }

    private int encodeNullableHeader(Object[] arr, int count, byte[] buf, OutputStream out)
        throws IOException {
      int[] map = encodingPosToIndex;
      if (count <= 64) {
        long nullMask = 0L;
        for (int pos = 0; pos < count; pos++) {
          int idx = identityPositions ? pos : map[pos];
          if (arr[idx] == null) {
            nullMask |= (1L << pos);
          }
        }
        return RowWireCodec.packHeader(count, nullMask, buf, 0, out);
      }
      return RowWireCodec.packWideNullHeaderFromArray(arr, map, identityPositions, count, buf, out);
    }

    @Override
    public Row decode(InputStream inStream) throws IOException {
      if (schemaStaticEncoding) {
        int localFieldCount = fieldCount;
        if (localFieldCount == 0) {
          return Row.attachValues(schema, EMPTY_VALUES);
        }
        RowFieldCodec codec = fieldCodec;
        if (codec != null) {
          if (!chunkedFieldCodec) {
            return Row.attachValues(schema, codec.decodeNoNulls(inStream, coders, elemCoders));
          }
          if (!needsDecodeScratch) {
            return Row.attachValues(
                schema, codec.decodeNoNullsWide(inStream, coders, elemCoders, null));
          }
          RowWireCodec.ScratchPool pool = RowWireCodec.scratchPool();
          byte[] buf = pool.acquire();
          try {
            return Row.attachValues(
                schema, codec.decodeNoNullsWide(inStream, coders, elemCoders, buf));
          } finally {
            pool.release(buf);
          }
        }
        Object[] fieldValues = new Object[localFieldCount];
        decodeNoNullLoop(fieldValues, localFieldCount, inStream);
        return Row.attachValues(schema, fieldValues);
      }

      int streamFieldCount = RowWireCodec.readVarInt(inStream);
      int nullByteLen = RowWireCodec.readVarInt(inStream);
      return decodeAfterNullByteLen(streamFieldCount, nullByteLen, inStream);
    }

    Row decodeAfterNullByteLen(int streamFieldCount, int nullByteLen, InputStream inStream)
        throws IOException {
      if (nullByteLen < 0) {
        throw new CoderException("Invalid null bitset length: " + nullByteLen);
      }
      int localFieldCount = fieldCount;
      if (localFieldCount == 0) {
        if (nullByteLen > 0) {
          RowWireCodec.skipExact(inStream, nullByteLen);
        }
        return Row.attachValues(schema, EMPTY_VALUES);
      }

      RowFieldCodec codec = fieldCodec;
      boolean hasChunked = codec != null && chunkedFieldCodec;
      if (nullByteLen == 0) {
        if (codec != null && streamFieldCount >= localFieldCount) {
          if (!hasChunked) {
            return Row.attachValues(schema, codec.decodeNoNulls(inStream, coders, elemCoders));
          }
          if (!needsDecodeScratch) {
            return Row.attachValues(
                schema, codec.decodeNoNullsWide(inStream, coders, elemCoders, null));
          }
          RowWireCodec.ScratchPool pool = RowWireCodec.scratchPool();
          byte[] buf = pool.acquire();
          try {
            return Row.attachValues(
                schema, codec.decodeNoNullsWide(inStream, coders, elemCoders, buf));
          } finally {
            pool.release(buf);
          }
        }
        Object[] fieldValues = new Object[localFieldCount];
        int decodeCount = Math.min(streamFieldCount, localFieldCount);
        decodeNoNullLoop(fieldValues, decodeCount, inStream);
        return Row.attachValues(schema, fieldValues);
      }

      if (nullByteLen <= 8 && !hasChunked) {
        RowWireCodec.ScratchPool pool = RowWireCodec.scratchPool();
        byte[] buf = pool.acquire();
        try {
          long nullMask = RowWireCodec.readNullMask(inStream, nullByteLen, buf);
          if (codec != null && streamFieldCount >= localFieldCount) {
            return Row.attachValues(
                schema, codec.decodeNullable(inStream, coders, elemCoders, nullMask, buf));
          }
          Object[] fieldValues = new Object[localFieldCount];
          int decodeCount = Math.min(streamFieldCount, localFieldCount);
          FieldKind[] kinds = fieldKinds;
          Coder[] localCoders = coders;
          Coder[] localElemCoders = elemCoders;
          int[] map = encodingPosToIndex;
          for (int pos = 0; pos < decodeCount; pos++) {
            if (pos >= 64 || (nullMask & (1L << pos)) == 0L) {
              fieldValues[identityPositions ? pos : map[pos]] =
                  decodeField(
                      kinds[pos],
                      localCoders[pos],
                      localElemCoders != null ? localElemCoders[pos] : null,
                      inStream,
                      buf);
            }
          }
          return Row.attachValues(schema, fieldValues);
        } finally {
          pool.release(buf);
        }
      }

      RowWireCodec.ScratchPool pool = RowWireCodec.scratchPool();
      byte[] nullScratch = pool.acquire();
      @Nullable byte[] buf = null;
      try {
        if (needsDecodeScratch) {
          buf = pool.acquire();
        }
        byte[] nullBytes = RowWireCodec.readNullBytes(inStream, nullByteLen, nullScratch);
        if (hasChunked
            && codec.supportsNullableWideDecode()
            && streamFieldCount >= localFieldCount) {
          return Row.attachValues(
              schema,
              codec.decodeNullableWide(inStream, coders, elemCoders, nullBytes, nullByteLen, buf));
        }
        Object[] fieldValues = new Object[localFieldCount];
        int decodeCount = Math.min(streamFieldCount, localFieldCount);
        FieldKind[] kinds = fieldKinds;
        Coder[] localCoders = coders;
        Coder[] localElemCoders = elemCoders;
        int[] map = encodingPosToIndex;
        for (int pos = 0; pos < decodeCount; pos++) {
          if (!RowWireCodec.isNullBitSet(nullBytes, nullByteLen, pos)) {
            fieldValues[identityPositions ? pos : map[pos]] =
                decodeField(
                    kinds[pos],
                    localCoders[pos],
                    localElemCoders != null ? localElemCoders[pos] : null,
                    inStream,
                    buf);
          }
        }
        return Row.attachValues(schema, fieldValues);
      } finally {
        if (buf != null) {
          pool.release(buf);
        }
        pool.release(nullScratch);
      }
    }

    private void decodeNoNullLoop(Object[] fieldValues, int decodeCount, InputStream inStream)
        throws IOException {
      FieldKind[] kinds = fieldKinds;
      Coder[] localCoders = coders;
      Coder[] localElemCoders = elemCoders;
      int[] map = encodingPosToIndex;
      if (!needsDecodeScratch) {
        for (int pos = 0; pos < decodeCount; pos++) {
          fieldValues[identityPositions ? pos : map[pos]] =
              decodeField(
                  kinds[pos],
                  localCoders[pos],
                  localElemCoders != null ? localElemCoders[pos] : null,
                  inStream,
                  null);
        }
        return;
      }
      RowWireCodec.ScratchPool pool = RowWireCodec.scratchPool();
      byte[] buf = pool.acquire();
      try {
        for (int pos = 0; pos < decodeCount; pos++) {
          fieldValues[identityPositions ? pos : map[pos]] =
              decodeField(
                  kinds[pos],
                  localCoders[pos],
                  localElemCoders != null ? localElemCoders[pos] : null,
                  inStream,
                  buf);
        }
      } finally {
        pool.release(buf);
      }
    }

    // Intentionally inherits Coder.isRegisterByteSizeObserverCheap -> false so callers like
    // StateBackedIterable sample rows rather than running O(fields) / O(chars) sizing on every
    // element (matching AvroCoder, ProtoCoder, and StringUtf8Coder).

    @Override
    @SuppressWarnings("unchecked")
    public void registerByteSizeObserver(Row value, ElementByteSizeObserver observer)
        throws Exception {
      if (value == null) {
        throw new CoderException("cannot observe a null Row");
      }
      boolean staticEncoding = value.getSchema().isStaticEncoding();
      if (fixedPayloadSize >= 0L) {
        observer.update(staticEncoding ? fixedPayloadSize : (defaultHeaderSize + fixedPayloadSize));
        return;
      }

      int count = fieldCount;
      checkState(value.getFieldCount() == value.getSchema().getFieldCount());
      checkState(count == value.getFieldCount());

      long directBytes = 0L;
      int highestNullPos = -1;
      FieldKind[] kinds = fieldKinds;
      Coder[] localCoders = coders;
      int[] map = encodingPosToIndex;

      if (!staticEncoding) {
        directBytes += VarInt.getLength(count);
      }

      Object[] rawArr =
          value instanceof RowWithStorage ? ((RowWithStorage) value).getRawArray() : null;
      for (int pos = 0; pos < count; pos++) {
        int idx = identityPositions ? pos : map[pos];
        Object fv = rawArr != null ? rawArr[idx] : value.getValue(idx);
        if (fv == null) {
          if (hasNullableFields) {
            highestNullPos = pos;
          }
          continue;
        }
        switch (kinds[pos]) {
          case BYTE:
          case BOOLEAN:
            directBytes += 1L;
            break;
          case INT16:
            directBytes += 2L;
            break;
          case FLOAT:
            directBytes += 4L;
            break;
          case DOUBLE:
          case DATETIME:
            directBytes += 8L;
            break;
          case INT32:
            directBytes += VarInt.getLength(((Integer) fv).intValue());
            break;
          case INT64:
            directBytes += VarInt.getLength(((Long) fv).longValue());
            break;
          case BYTES:
            directBytes += RowWireCodec.sizeOfBytes((byte[]) fv);
            break;
          case STRING:
            directBytes += RowWireCodec.sizeOfString((String) fv);
            break;
          case DECIMAL:
            directBytes += RowWireCodec.sizeOfDecimal((BigDecimal) fv);
            break;
          case DATE:
            directBytes += RowWireCodec.sizeOfLocalDate((LocalDate) fv);
            break;
          case TIME:
            directBytes += RowWireCodec.sizeOfLocalTime((LocalTime) fv);
            break;
          case LOCAL_DATETIME:
            directBytes += RowWireCodec.sizeOfLocalDateTime((LocalDateTime) fv);
            break;
          case UUID:
            directBytes += RowWireCodec.sizeOfUuid((UUID) fv);
            break;
          case MICROS_INSTANT:
            directBytes += RowWireCodec.sizeOfMicrosInstant((java.time.Instant) fv);
            break;
          case NANOS_INSTANT:
            directBytes += RowWireCodec.sizeOfNanosInstant((java.time.Instant) fv);
            break;
          case NANOS_DURATION:
            directBytes += RowWireCodec.sizeOfNanosDuration((Duration) fv);
            break;
          case STRING_LIST:
            if (fv instanceof Collection && !(fv instanceof ElementByteSizeObservableIterable)) {
              directBytes += RowWireCodec.sizeOfStringCollection((Collection<String>) fv);
            } else {
              localCoders[pos].registerByteSizeObserver(fv, observer);
            }
            break;
          case INT32_LIST:
            if (fv instanceof Collection && !(fv instanceof ElementByteSizeObservableIterable)) {
              directBytes += RowWireCodec.sizeOfInt32Collection((Collection<Integer>) fv);
            } else {
              localCoders[pos].registerByteSizeObserver(fv, observer);
            }
            break;
          case INT64_LIST:
            if (fv instanceof Collection && !(fv instanceof ElementByteSizeObservableIterable)) {
              directBytes += RowWireCodec.sizeOfInt64Collection((Collection<Long>) fv);
            } else {
              localCoders[pos].registerByteSizeObserver(fv, observer);
            }
            break;
          case DOUBLE_LIST:
            if (fv instanceof Collection && !(fv instanceof ElementByteSizeObservableIterable)) {
              directBytes += RowWireCodec.sizeOfDoubleCollection((Collection<Double>) fv);
            } else {
              localCoders[pos].registerByteSizeObserver(fv, observer);
            }
            break;
          case STRING_LONG_MAP:
            directBytes += RowWireCodec.sizeOfStringLongMap((Map<String, Long>) fv);
            break;
          case STRING_STRING_MAP:
            directBytes += RowWireCodec.sizeOfStringStringMap((Map<String, String>) fv);
            break;
          case STRING_INT_MAP:
            directBytes += RowWireCodec.sizeOfStringIntMap((Map<String, Integer>) fv);
            break;
          case STRING_DOUBLE_MAP:
            directBytes += RowWireCodec.sizeOfStringDoubleMap((Map<String, Double>) fv);
            break;
          case ROW:
          case ROW_LIST:
          case OTHER:
            localCoders[pos].registerByteSizeObserver(fv, observer);
            break;
        }
      }

      if (!staticEncoding) {
        directBytes += RowWireCodec.sizeOfNullMask(highestNullPos);
      }
      if (directBytes > 0L || count == 0) {
        observer.update(directBytes);
      }
    }

    @Override
    public void verifyDeterministic() throws NonDeterministicException {
      Coder.verifyDeterministic(
          this, "All fields must have deterministic encoding", Arrays.asList(coders));
    }

    @Override
    public boolean consistentWithEquals() {
      return true;
    }
  }
}
