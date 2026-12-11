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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Map;
import java.util.UUID;
import net.bytebuddy.jar.asm.MethodVisitor;
import net.bytebuddy.jar.asm.Opcodes;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.ReadableInstant;

/**
 * Field classification, ASM bytecode emission, and interpreted fallback helpers for {@link
 * RowCoderGenerator}.
 */
@SuppressWarnings({
  "nullness", // TODO(https://github.com/apache/beam/issues/20497)
  "rawtypes"
})
final class RowCoderGeneratorUtils {
  static final String ROW_WIRE_CODEC = "org/apache/beam/sdk/coders/RowWireCodec";
  static final String SCRATCH_POOL = "org/apache/beam/sdk/coders/RowWireCodec$ScratchPool";
  static final String SCRATCH_POOL_DESC = "Lorg/apache/beam/sdk/coders/RowWireCodec$ScratchPool;";
  static final String CODER_TYPE = "org/apache/beam/sdk/coders/Coder";
  static final String ROW_TYPE = "org/apache/beam/sdk/values/Row";
  static final String OUT_DESC = "Ljava/io/OutputStream;";
  static final String IN_DESC = "Ljava/io/InputStream;";
  static final String CODER_DESC = "Lorg/apache/beam/sdk/coders/Coder;";
  static final String PACK_SUFFIX = "[BI" + OUT_DESC + ")I";

  private RowCoderGeneratorUtils() {}

  /**
   * Classification tags for direct {@link RowWireCodec} dispatch in both generated {@link
   * RowCoderGenerator.RowFieldCodec} bytecode and the interpreted fallback path.
   */
  enum FieldKind {
    BYTE(1, true, false),
    INT16(2, true, true),
    INT32(-1, true, false),
    INT64(-1, true, false),
    FLOAT(4, true, true),
    DOUBLE(8, true, true),
    BOOLEAN(1, true, false),
    DATETIME(8, true, true),
    STRING(-1, false, true),
    BYTES(-1, true, false),
    ROW(-1, false, false),
    DECIMAL(-1, true, true),
    OTHER(-1, false, false),
    DATE(-1, true, false),
    TIME(-1, true, false),
    LOCAL_DATETIME(-1, true, false),
    UUID(-1, true, false),
    MICROS_INSTANT(-1, true, false),
    NANOS_INSTANT(-1, true, false),
    NANOS_DURATION(-1, true, false),
    STRING_LIST(-1, false, true),
    INT32_LIST(-1, false, true),
    INT64_LIST(-1, false, true),
    DOUBLE_LIST(-1, false, true),
    ROW_LIST(-1, false, false),
    STRING_LONG_MAP(-1, false, true),
    STRING_STRING_MAP(-1, false, true),
    STRING_INT_MAP(-1, false, true),
    STRING_DOUBLE_MAP(-1, false, true);

    /** Encoded byte width if fixed across all non-null values, or {@code -1} if variable-length. */
    final int fixedByteSize;

    /** Whether {@code isRegisterByteSizeObserverCheap} is unconditionally {@code true}. */
    final boolean alwaysCheap;

    /** Whether decoding this kind reads through a per-thread scratch {@code byte[]}. */
    final boolean needsScratchForDecode;

    FieldKind(int fixedByteSize, boolean alwaysCheap, boolean needsScratchForDecode) {
      this.fixedByteSize = fixedByteSize;
      this.alwaysCheap = alwaysCheap;
      this.needsScratchForDecode = needsScratchForDecode;
    }
  }

  static boolean needsScratchForDecode(FieldKind[] fieldKinds) {
    for (FieldKind kind : fieldKinds) {
      if (kind.needsScratchForDecode) {
        return true;
      }
    }
    return false;
  }

  static void pushInt(MethodVisitor mv, int value) {
    if (value >= -1 && value <= 5) {
      mv.visitInsn(Opcodes.ICONST_0 + value);
    } else if (value >= Byte.MIN_VALUE && value <= Byte.MAX_VALUE) {
      mv.visitIntInsn(Opcodes.BIPUSH, value);
    } else if (value >= Short.MIN_VALUE && value <= Short.MAX_VALUE) {
      mv.visitIntInsn(Opcodes.SIPUSH, value);
    } else {
      mv.visitLdcInsn(value);
    }
  }

  /** Emits a buffered pack call for a non-null field value loaded in {@code valLocal}. */
  static void emitPackFieldValue(
      MethodVisitor mv,
      FieldKind kind,
      int pos,
      int valLocal,
      int outLocal,
      int codersLocal,
      int elemCodersLocal,
      int bufLocal,
      int posLocal) {
    switch (kind) {
      case BYTE:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/Byte");
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "java/lang/Byte", "byteValue", "()B", false);
        emitPackCall(mv, "packByte", "(B" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
        break;
      case INT16:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/Short");
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "java/lang/Short", "shortValue", "()S", false);
        emitPackCall(mv, "packInt16", "(S" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
        break;
      case INT32:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/Integer");
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "java/lang/Integer", "intValue", "()I", false);
        emitPackCall(mv, "packVarInt", "(I" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
        break;
      case INT64:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/Long");
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "java/lang/Long", "longValue", "()J", false);
        emitPackCall(mv, "packVarLong", "(J" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
        break;
      case FLOAT:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/Float");
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "java/lang/Float", "floatValue", "()F", false);
        emitPackCall(mv, "packFloat", "(F" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
        break;
      case DOUBLE:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/Double");
        mv.visitMethodInsn(Opcodes.INVOKEVIRTUAL, "java/lang/Double", "doubleValue", "()D", false);
        emitPackCall(mv, "packDouble", "(D" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
        break;
      case BOOLEAN:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/Boolean");
        mv.visitMethodInsn(
            Opcodes.INVOKEVIRTUAL, "java/lang/Boolean", "booleanValue", "()Z", false);
        emitPackCall(mv, "packBoolean", "(Z" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
        break;
      case DATETIME:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "org/joda/time/ReadableInstant");
        emitPackCall(
            mv,
            "packDateTime",
            "(Lorg/joda/time/ReadableInstant;" + PACK_SUFFIX,
            bufLocal,
            posLocal,
            outLocal);
        break;
      case STRING:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/String");
        emitPackCall(
            mv, "packString", "(Ljava/lang/String;" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
        break;
      case BYTES:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "[B");
        emitPackCall(mv, "packBytes", "([B" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
        break;
      case DECIMAL:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/math/BigDecimal");
        emitPackCall(
            mv,
            "packDecimal",
            "(Ljava/math/BigDecimal;" + PACK_SUFFIX,
            bufLocal,
            posLocal,
            outLocal);
        break;
      case DATE:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/time/LocalDate");
        emitPackCall(
            mv,
            "packLocalDate",
            "(Ljava/time/LocalDate;" + PACK_SUFFIX,
            bufLocal,
            posLocal,
            outLocal);
        break;
      case TIME:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/time/LocalTime");
        emitPackCall(
            mv,
            "packLocalTime",
            "(Ljava/time/LocalTime;" + PACK_SUFFIX,
            bufLocal,
            posLocal,
            outLocal);
        break;
      case LOCAL_DATETIME:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/time/LocalDateTime");
        emitPackCall(
            mv,
            "packLocalDateTime",
            "(Ljava/time/LocalDateTime;" + PACK_SUFFIX,
            bufLocal,
            posLocal,
            outLocal);
        break;
      case UUID:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/util/UUID");
        emitPackCall(
            mv, "packUuid", "(Ljava/util/UUID;" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
        break;
      case MICROS_INSTANT:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/time/Instant");
        emitPackCall(
            mv,
            "packMicrosInstant",
            "(Ljava/time/Instant;" + PACK_SUFFIX,
            bufLocal,
            posLocal,
            outLocal);
        break;
      case NANOS_INSTANT:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/time/Instant");
        emitPackCall(
            mv,
            "packNanosInstant",
            "(Ljava/time/Instant;" + PACK_SUFFIX,
            bufLocal,
            posLocal,
            outLocal);
        break;
      case NANOS_DURATION:
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/time/Duration");
        emitPackCall(
            mv,
            "packNanosDuration",
            "(Ljava/time/Duration;" + PACK_SUFFIX,
            bufLocal,
            posLocal,
            outLocal);
        break;
      case STRING_LIST:
        emitPackIterableCall(
            mv, "packStringIterable", pos, valLocal, bufLocal, posLocal, outLocal, codersLocal);
        break;
      case INT32_LIST:
        emitPackIterableCall(
            mv, "packInt32Iterable", pos, valLocal, bufLocal, posLocal, outLocal, codersLocal);
        break;
      case INT64_LIST:
        emitPackIterableCall(
            mv, "packInt64Iterable", pos, valLocal, bufLocal, posLocal, outLocal, codersLocal);
        break;
      case DOUBLE_LIST:
        emitPackIterableCall(
            mv, "packDoubleIterable", pos, valLocal, bufLocal, posLocal, outLocal, codersLocal);
        break;
      case ROW_LIST:
        // Flush buffered bytes before calling nested row element coder.
        emitFlush(mv, bufLocal, posLocal, outLocal);
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/Iterable");
        mv.visitVarInsn(Opcodes.ALOAD, elemCodersLocal);
        pushInt(mv, pos);
        mv.visitInsn(Opcodes.AALOAD);
        mv.visitVarInsn(Opcodes.ALOAD, outLocal);
        mv.visitVarInsn(Opcodes.ALOAD, codersLocal);
        pushInt(mv, pos);
        mv.visitInsn(Opcodes.AALOAD);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "writeElementIterable",
            "(Ljava/lang/Iterable;" + CODER_DESC + OUT_DESC + CODER_DESC + ")V",
            false);
        break;
      case STRING_LONG_MAP:
        emitPackMapCall(mv, "packStringLongMap", valLocal, bufLocal, posLocal, outLocal);
        break;
      case STRING_STRING_MAP:
        emitPackMapCall(mv, "packStringStringMap", valLocal, bufLocal, posLocal, outLocal);
        break;
      case STRING_INT_MAP:
        emitPackMapCall(mv, "packStringIntMap", valLocal, bufLocal, posLocal, outLocal);
        break;
      case STRING_DOUBLE_MAP:
        emitPackMapCall(mv, "packStringDoubleMap", valLocal, bufLocal, posLocal, outLocal);
        break;
      case ROW:
      case OTHER:
        // Flush buffered bytes before invoking nested/arbitrary Coder.encode.
        emitFlush(mv, bufLocal, posLocal, outLocal);
        mv.visitVarInsn(Opcodes.ALOAD, codersLocal);
        pushInt(mv, pos);
        mv.visitInsn(Opcodes.AALOAD);
        mv.visitVarInsn(Opcodes.ALOAD, valLocal);
        mv.visitVarInsn(Opcodes.ALOAD, outLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKEVIRTUAL,
            CODER_TYPE,
            "encode",
            "(Ljava/lang/Object;" + OUT_DESC + ")V",
            false);
        break;
    }
  }

  static void emitPackCall(
      MethodVisitor mv, String method, String desc, int bufLocal, int posLocal, int outLocal) {
    mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
    mv.visitVarInsn(Opcodes.ILOAD, posLocal);
    mv.visitVarInsn(Opcodes.ALOAD, outLocal);
    mv.visitMethodInsn(Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, method, desc, false);
    mv.visitVarInsn(Opcodes.ISTORE, posLocal);
  }

  static void emitFlush(MethodVisitor mv, int bufLocal, int posLocal, int outLocal) {
    mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
    mv.visitVarInsn(Opcodes.ILOAD, posLocal);
    mv.visitVarInsn(Opcodes.ALOAD, outLocal);
    mv.visitMethodInsn(
        Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "flush", "([BI" + OUT_DESC + ")I", false);
    mv.visitVarInsn(Opcodes.ISTORE, posLocal);
  }

  private static void emitPackIterableCall(
      MethodVisitor mv,
      String methodName,
      int pos,
      int valLocal,
      int bufLocal,
      int posLocal,
      int outLocal,
      int codersLocal) {
    mv.visitVarInsn(Opcodes.ALOAD, valLocal);
    mv.visitTypeInsn(Opcodes.CHECKCAST, "java/lang/Iterable");
    mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
    mv.visitVarInsn(Opcodes.ILOAD, posLocal);
    mv.visitVarInsn(Opcodes.ALOAD, outLocal);
    mv.visitVarInsn(Opcodes.ALOAD, codersLocal);
    pushInt(mv, pos);
    mv.visitInsn(Opcodes.AALOAD);
    mv.visitMethodInsn(
        Opcodes.INVOKESTATIC,
        ROW_WIRE_CODEC,
        methodName,
        "(Ljava/lang/Iterable;[BI" + OUT_DESC + CODER_DESC + ")I",
        false);
    mv.visitVarInsn(Opcodes.ISTORE, posLocal);
  }

  private static void emitPackMapCall(
      MethodVisitor mv, String methodName, int valLocal, int bufLocal, int posLocal, int outLocal) {
    mv.visitVarInsn(Opcodes.ALOAD, valLocal);
    mv.visitTypeInsn(Opcodes.CHECKCAST, "java/util/Map");
    emitPackCall(mv, methodName, "(Ljava/util/Map;" + PACK_SUFFIX, bufLocal, posLocal, outLocal);
  }

  /**
   * Pushes the decoded boxed/object field value onto the operand stack using hoisted {@code
   * bufLocal}.
   */
  static void emitReadFieldValue(
      MethodVisitor mv,
      FieldKind kind,
      int pos,
      int inLocal,
      int codersLocal,
      int elemCodersLocal,
      int bufLocal) {
    switch (kind) {
      case BYTE:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "readByte", "(" + IN_DESC + ")B", false);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, "java/lang/Byte", "valueOf", "(B)Ljava/lang/Byte;", false);
        break;
      case INT16:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "readInt16", "(" + IN_DESC + "[B)S", false);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, "java/lang/Short", "valueOf", "(S)Ljava/lang/Short;", false);
        break;
      case INT32:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "readVarInt", "(" + IN_DESC + ")I", false);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, "java/lang/Integer", "valueOf", "(I)Ljava/lang/Integer;", false);
        break;
      case INT64:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "readVarLong", "(" + IN_DESC + ")J", false);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, "java/lang/Long", "valueOf", "(J)Ljava/lang/Long;", false);
        break;
      case FLOAT:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "readFloat", "(" + IN_DESC + "[B)F", false);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, "java/lang/Float", "valueOf", "(F)Ljava/lang/Float;", false);
        break;
      case DOUBLE:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "readDouble", "(" + IN_DESC + "[B)D", false);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, "java/lang/Double", "valueOf", "(D)Ljava/lang/Double;", false);
        break;
      case BOOLEAN:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "readBoolean", "(" + IN_DESC + ")Z", false);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, "java/lang/Boolean", "valueOf", "(Z)Ljava/lang/Boolean;", false);
        break;
      case DATETIME:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readDateTime",
            "(" + IN_DESC + "[B)Lorg/joda/time/Instant;",
            false);
        break;
      case STRING:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readString",
            "(" + IN_DESC + "[B)Ljava/lang/String;",
            false);
        break;
      case BYTES:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC, ROW_WIRE_CODEC, "readBytes", "(" + IN_DESC + ")[B", false);
        break;
      case DECIMAL:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readDecimal",
            "(" + IN_DESC + "[B)Ljava/math/BigDecimal;",
            false);
        break;
      case DATE:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readLocalDate",
            "(" + IN_DESC + ")Ljava/time/LocalDate;",
            false);
        break;
      case TIME:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readLocalTime",
            "(" + IN_DESC + ")Ljava/time/LocalTime;",
            false);
        break;
      case LOCAL_DATETIME:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readLocalDateTime",
            "(" + IN_DESC + ")Ljava/time/LocalDateTime;",
            false);
        break;
      case UUID:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readUuid",
            "(" + IN_DESC + ")Ljava/util/UUID;",
            false);
        break;
      case MICROS_INSTANT:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readMicrosInstant",
            "(" + IN_DESC + ")Ljava/time/Instant;",
            false);
        break;
      case NANOS_INSTANT:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readNanosInstant",
            "(" + IN_DESC + ")Ljava/time/Instant;",
            false);
        break;
      case NANOS_DURATION:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readNanosDuration",
            "(" + IN_DESC + ")Ljava/time/Duration;",
            false);
        break;
      case STRING_LIST:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readStringList",
            "(" + IN_DESC + "[B)Ljava/util/List;",
            false);
        break;
      case INT32_LIST:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readInt32List",
            "(" + IN_DESC + "[B)Ljava/util/List;",
            false);
        break;
      case INT64_LIST:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readInt64List",
            "(" + IN_DESC + "[B)Ljava/util/List;",
            false);
        break;
      case DOUBLE_LIST:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readDoubleList",
            "(" + IN_DESC + "[B)Ljava/util/List;",
            false);
        break;
      case ROW_LIST:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, elemCodersLocal);
        pushInt(mv, pos);
        mv.visitInsn(Opcodes.AALOAD);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readElementList",
            "(" + IN_DESC + CODER_DESC + ")Ljava/util/List;",
            false);
        break;
      case STRING_LONG_MAP:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readStringLongMap",
            "(" + IN_DESC + "[B)Ljava/util/Map;",
            false);
        break;
      case STRING_STRING_MAP:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readStringStringMap",
            "(" + IN_DESC + "[B)Ljava/util/Map;",
            false);
        break;
      case STRING_INT_MAP:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readStringIntMap",
            "(" + IN_DESC + "[B)Ljava/util/Map;",
            false);
        break;
      case STRING_DOUBLE_MAP:
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitVarInsn(Opcodes.ALOAD, bufLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKESTATIC,
            ROW_WIRE_CODEC,
            "readStringDoubleMap",
            "(" + IN_DESC + "[B)Ljava/util/Map;",
            false);
        break;
      case ROW:
      case OTHER:
        mv.visitVarInsn(Opcodes.ALOAD, codersLocal);
        pushInt(mv, pos);
        mv.visitInsn(Opcodes.AALOAD);
        mv.visitVarInsn(Opcodes.ALOAD, inLocal);
        mv.visitMethodInsn(
            Opcodes.INVOKEVIRTUAL,
            CODER_TYPE,
            "decode",
            "(" + IN_DESC + ")Ljava/lang/Object;",
            false);
        break;
    }
  }

  /** Interpreted fallback encoder for a single non-null field. */
  @SuppressWarnings("unchecked")
  static int packField(
      FieldKind kind,
      Coder coder,
      @Nullable Coder elemCoder,
      Object fieldValue,
      byte[] buf,
      int pos,
      OutputStream out)
      throws IOException {
    switch (kind) {
      case BYTE:
        return RowWireCodec.packByte(((Byte) fieldValue).byteValue(), buf, pos, out);
      case INT16:
        return RowWireCodec.packInt16(((Short) fieldValue).shortValue(), buf, pos, out);
      case INT32:
        return RowWireCodec.packVarInt(((Integer) fieldValue).intValue(), buf, pos, out);
      case INT64:
        return RowWireCodec.packVarLong(((Long) fieldValue).longValue(), buf, pos, out);
      case FLOAT:
        return RowWireCodec.packFloat(((Float) fieldValue).floatValue(), buf, pos, out);
      case DOUBLE:
        return RowWireCodec.packDouble(((Double) fieldValue).doubleValue(), buf, pos, out);
      case BOOLEAN:
        return RowWireCodec.packBoolean(((Boolean) fieldValue).booleanValue(), buf, pos, out);
      case DATETIME:
        return RowWireCodec.packDateTime((ReadableInstant) fieldValue, buf, pos, out);
      case STRING:
        return RowWireCodec.packString((String) fieldValue, buf, pos, out);
      case BYTES:
        return RowWireCodec.packBytes((byte[]) fieldValue, buf, pos, out);
      case DECIMAL:
        return RowWireCodec.packDecimal((BigDecimal) fieldValue, buf, pos, out);
      case DATE:
        return RowWireCodec.packLocalDate((LocalDate) fieldValue, buf, pos, out);
      case TIME:
        return RowWireCodec.packLocalTime((LocalTime) fieldValue, buf, pos, out);
      case LOCAL_DATETIME:
        return RowWireCodec.packLocalDateTime((LocalDateTime) fieldValue, buf, pos, out);
      case UUID:
        return RowWireCodec.packUuid((UUID) fieldValue, buf, pos, out);
      case MICROS_INSTANT:
        return RowWireCodec.packMicrosInstant((java.time.Instant) fieldValue, buf, pos, out);
      case NANOS_INSTANT:
        return RowWireCodec.packNanosInstant((java.time.Instant) fieldValue, buf, pos, out);
      case NANOS_DURATION:
        return RowWireCodec.packNanosDuration((Duration) fieldValue, buf, pos, out);
      case STRING_LIST:
        return RowWireCodec.packStringIterable((Iterable<String>) fieldValue, buf, pos, out, coder);
      case INT32_LIST:
        return RowWireCodec.packInt32Iterable((Iterable<Integer>) fieldValue, buf, pos, out, coder);
      case INT64_LIST:
        return RowWireCodec.packInt64Iterable((Iterable<Long>) fieldValue, buf, pos, out, coder);
      case DOUBLE_LIST:
        return RowWireCodec.packDoubleIterable((Iterable<Double>) fieldValue, buf, pos, out, coder);
      case ROW_LIST:
        RowWireCodec.flush(buf, pos, out);
        RowWireCodec.writeElementIterable((Iterable) fieldValue, elemCoder, out, coder);
        return 0;
      case STRING_LONG_MAP:
        return RowWireCodec.packStringLongMap((Map<String, Long>) fieldValue, buf, pos, out);
      case STRING_STRING_MAP:
        return RowWireCodec.packStringStringMap((Map<String, String>) fieldValue, buf, pos, out);
      case STRING_INT_MAP:
        return RowWireCodec.packStringIntMap((Map<String, Integer>) fieldValue, buf, pos, out);
      case STRING_DOUBLE_MAP:
        return RowWireCodec.packStringDoubleMap((Map<String, Double>) fieldValue, buf, pos, out);
      case ROW:
      case OTHER:
        RowWireCodec.flush(buf, pos, out);
        coder.encode(fieldValue, out);
        return 0;
    }
    throw new AssertionError("Unhandled FieldKind: " + kind);
  }

  /** Interpreted fallback decoder for a single non-null field. */
  static Object decodeField(
      FieldKind kind, Coder coder, @Nullable Coder elemCoder, InputStream in, byte[] buf)
      throws IOException {
    switch (kind) {
      case BYTE:
        return RowWireCodec.readByte(in);
      case INT16:
        return RowWireCodec.readInt16(in, buf);
      case INT32:
        return RowWireCodec.readVarInt(in);
      case INT64:
        return RowWireCodec.readVarLong(in);
      case FLOAT:
        return RowWireCodec.readFloat(in, buf);
      case DOUBLE:
        return RowWireCodec.readDouble(in, buf);
      case BOOLEAN:
        return RowWireCodec.readBoolean(in) ? Boolean.TRUE : Boolean.FALSE;
      case DATETIME:
        return RowWireCodec.readDateTime(in, buf);
      case STRING:
        return RowWireCodec.readString(in, buf);
      case BYTES:
        return RowWireCodec.readBytes(in);
      case DECIMAL:
        return RowWireCodec.readDecimal(in, buf);
      case DATE:
        return RowWireCodec.readLocalDate(in);
      case TIME:
        return RowWireCodec.readLocalTime(in);
      case LOCAL_DATETIME:
        return RowWireCodec.readLocalDateTime(in);
      case UUID:
        return RowWireCodec.readUuid(in);
      case MICROS_INSTANT:
        return RowWireCodec.readMicrosInstant(in);
      case NANOS_INSTANT:
        return RowWireCodec.readNanosInstant(in);
      case NANOS_DURATION:
        return RowWireCodec.readNanosDuration(in);
      case STRING_LIST:
        return RowWireCodec.readStringList(in, buf);
      case INT32_LIST:
        return RowWireCodec.readInt32List(in, buf);
      case INT64_LIST:
        return RowWireCodec.readInt64List(in, buf);
      case DOUBLE_LIST:
        return RowWireCodec.readDoubleList(in, buf);
      case ROW_LIST:
        return RowWireCodec.readElementList(in, elemCoder);
      case STRING_LONG_MAP:
        return RowWireCodec.readStringLongMap(in, buf);
      case STRING_STRING_MAP:
        return RowWireCodec.readStringStringMap(in, buf);
      case STRING_INT_MAP:
        return RowWireCodec.readStringIntMap(in, buf);
      case STRING_DOUBLE_MAP:
        return RowWireCodec.readStringDoubleMap(in, buf);
      case ROW:
      case OTHER:
        return coder.decode(in);
    }
    throw new AssertionError("Unhandled FieldKind: " + kind);
  }
}
