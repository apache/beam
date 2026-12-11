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
package org.apache.beam.sdk.io.gcp.bigquery;

import com.google.protobuf.ByteString;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import org.apache.beam.sdk.util.StripedObjectPool;

/**
 * Single-pass, growable protobuf wire-format writer with optimistic 1-byte length-prefix
 * backpatching for nested submessages and a single-pass ASCII fast path for strings.
 *
 * <p>Designed for BigQuery Storage Write API serializers (both Beam {@code Row} and {@code
 * TableRow}) to write protobuf wire bytes directly without constructing intermediate {@code
 * DynamicMessage} objects or performing a separate sizing pass.
 *
 * <p>Instances are pooled in a core-sized {@link StripedObjectPool} ({@link #POOL}) with a {@value
 * #MAX_POOLED_CAPACITY}-byte retention cap so memory retained across the JVM is strictly bounded
 * regardless of worker thread count (unlike {@link ThreadLocal}-backed buffers). Callers should
 * always pair {@link #acquire()} with {@link #release()} in a {@code try/finally} block:
 *
 * <pre>{@code
 * ProtoWireBuffer writer = ProtoWireBuffer.acquire();
 * try {
 *   writer.writeInt64(idTag, id);
 *   writer.writeString(nameTag, name);
 *   return writer.finishToByteArray();
 * } finally {
 *   writer.release();
 * }
 * }</pre>
 */
final class ProtoWireBuffer {
  static final int INITIAL_CAPACITY = 4096;
  static final int MAX_POOLED_CAPACITY = 64 * 1024;
  private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;
  private static final byte[] EMPTY_BYTES = new byte[0];

  // Standard tag bytes for BigQuery TimestampPicos: field 1 (seconds) and field 2 (picoseconds).
  private static final int TIMESTAMP_PICOS_SECONDS_TAG = 1 << 3;
  private static final int TIMESTAMP_PICOS_PICOS_TAG = 2 << 3;

  private static final byte[] BASE64_DECODE = new byte[128];

  static {
    Arrays.fill(BASE64_DECODE, (byte) -1);
    for (int i = 'A'; i <= 'Z'; i++) {
      BASE64_DECODE[i] = (byte) (i - 'A');
    }
    for (int i = 'a'; i <= 'z'; i++) {
      BASE64_DECODE[i] = (byte) (i - 'a' + 26);
    }
    for (int i = '0'; i <= '9'; i++) {
      BASE64_DECODE[i] = (byte) (i - '0' + 52);
    }
    BASE64_DECODE['+'] = 62;
    BASE64_DECODE['/'] = 63;
  }

  static final StripedObjectPool<ProtoWireBuffer> POOL =
      StripedObjectPool.coreSized(
          ProtoWireBuffer::new,
          buf -> {
            if (buf.buf.length > MAX_POOLED_CAPACITY) {
              return false;
            }
            buf.pos = 0;
            return true;
          });

  private byte[] buf;
  private int pos;

  ProtoWireBuffer() {
    this.buf = new byte[INITIAL_CAPACITY];
    this.pos = 0;
  }

  /** Acquires a reset {@link ProtoWireBuffer} from the bounded core-sized pool. */
  static ProtoWireBuffer acquire() {
    return POOL.acquire();
  }

  /**
   * Releases this buffer back to {@link #POOL} if its backing array does not exceed {@link
   * #MAX_POOLED_CAPACITY}; otherwise discards it for GC.
   */
  void release() {
    POOL.release(this);
  }

  /** Builds a protobuf wire tag for {@code fieldNumber} and {@code wireType}. */
  static int makeTag(int fieldNumber, int wireType) {
    return (fieldNumber << 3) | wireType;
  }

  /** Resets the write cursor to zero without shrinking the backing array. */
  void reset() {
    this.pos = 0;
  }

  /** Returns the number of bytes currently written to this buffer. */
  int size() {
    return pos;
  }

  /** Returns the current capacity of the backing byte array. */
  int capacity() {
    return buf.length;
  }

  private void ensureCapacity(long additional) {
    long required = pos + additional;
    if (required <= buf.length) {
      return;
    }
    grow(required);
  }

  private void grow(long minCapacity) {
    if (minCapacity > MAX_ARRAY_SIZE) {
      if (minCapacity > Integer.MAX_VALUE) {
        throw new OutOfMemoryError("Protobuf payload exceeds maximum byte array size");
      }
      buf = Arrays.copyOf(buf, (int) minCapacity);
      return;
    }
    long target = Math.max((long) buf.length << 1, minCapacity);
    int newCap = target <= MAX_ARRAY_SIZE ? (int) target : MAX_ARRAY_SIZE;
    buf = Arrays.copyOf(buf, newCap);
  }

  private void writeVarint32Unchecked(int value) {
    byte[] b = this.buf;
    int p = this.pos;
    while ((value & ~0x7F) != 0) {
      b[p++] = (byte) ((value & 0x7F) | 0x80);
      value >>>= 7;
    }
    b[p++] = (byte) value;
    this.pos = p;
  }

  private void writeVarint32At(int offset, int value) {
    byte[] b = this.buf;
    while ((value & ~0x7F) != 0) {
      b[offset++] = (byte) ((value & 0x7F) | 0x80);
      value >>>= 7;
    }
    b[offset] = (byte) value;
  }

  private void writeVarint64Unchecked(long value) {
    byte[] b = this.buf;
    int p = this.pos;
    while ((value & ~0x7FL) != 0L) {
      b[p++] = (byte) (((int) value & 0x7F) | 0x80);
      value >>>= 7;
    }
    b[p++] = (byte) value;
    this.pos = p;
  }

  static int varint32Size(int value) {
    if ((value & (~0 << 7)) == 0) {
      return 1;
    }
    if ((value & (~0 << 14)) == 0) {
      return 2;
    }
    if ((value & (~0 << 21)) == 0) {
      return 3;
    }
    if ((value & (~0 << 28)) == 0) {
      return 4;
    }
    return 5;
  }

  static int varint64Size(long value) {
    if ((value & (~0L << 7)) == 0L) {
      return 1;
    }
    if (value < 0L) {
      return 10;
    }
    int n = 2;
    if ((value & (~0L << 35)) != 0L) {
      n += 4;
      value >>>= 28;
    }
    if ((value & (~0L << 21)) != 0L) {
      n += 2;
      value >>>= 14;
    }
    if ((value & (~0L << 14)) != 0L) {
      n += 1;
    }
    return n;
  }

  /** Writes a protobuf {@code int64} field with precomputed {@code wireTag}. */
  void writeInt64(int wireTag, long value) {
    ensureCapacity(15L);
    writeVarint32Unchecked(wireTag);
    writeVarint64Unchecked(value);
  }

  /**
   * Writes a protobuf {@code int32} field with precomputed {@code wireTag}. Negative values are
   * sign-extended to a 10-byte 64-bit varint per the protobuf wire specification.
   */
  void writeInt32(int wireTag, int value) {
    ensureCapacity(15L);
    writeVarint32Unchecked(wireTag);
    if (value >= 0) {
      writeVarint32Unchecked(value);
    } else {
      // Protobuf TYPE_INT32 sign-extends negative values to a 10-byte 64-bit varint.
      writeVarint64Unchecked(value);
    }
  }

  /** Writes a protobuf {@code double} field with precomputed {@code wireTag}. */
  void writeDouble(int wireTag, double value) {
    ensureCapacity(13L);
    writeVarint32Unchecked(wireTag);
    long bits = Double.doubleToRawLongBits(value);
    byte[] b = this.buf;
    int p = this.pos;
    b[p] = (byte) bits;
    b[p + 1] = (byte) (bits >>> 8);
    b[p + 2] = (byte) (bits >>> 16);
    b[p + 3] = (byte) (bits >>> 24);
    b[p + 4] = (byte) (bits >>> 32);
    b[p + 5] = (byte) (bits >>> 40);
    b[p + 6] = (byte) (bits >>> 48);
    b[p + 7] = (byte) (bits >>> 56);
    this.pos = p + 8;
  }

  /** Writes a protobuf {@code bool} field with precomputed {@code wireTag}. */
  void writeBool(int wireTag, boolean value) {
    ensureCapacity(6L);
    writeVarint32Unchecked(wireTag);
    buf[pos++] = value ? (byte) 1 : (byte) 0;
  }

  /** Writes a protobuf {@code bytes} field from {@code value} with precomputed {@code wireTag}. */
  void writeByteArray(int wireTag, byte[] value) {
    int len = value.length;
    ensureCapacity(10L + len);
    writeVarint32Unchecked(wireTag);
    writeVarint32Unchecked(len);
    if (len > 0) {
      System.arraycopy(value, 0, buf, pos, len);
      pos += len;
    }
  }

  /**
   * Writes a protobuf {@code bytes} field from a slice of {@code value} with precomputed {@code
   * wireTag}.
   */
  void writeByteArray(int wireTag, byte[] value, int offset, int length) {
    if (offset < 0 || length < 0 || offset > value.length - length) {
      throw new IndexOutOfBoundsException(
          "offset=" + offset + ", length=" + length + ", array.length=" + value.length);
    }
    ensureCapacity(10L + length);
    writeVarint32Unchecked(wireTag);
    writeVarint32Unchecked(length);
    if (length > 0) {
      System.arraycopy(value, offset, buf, pos, length);
      pos += length;
    }
  }

  /**
   * Writes a protobuf {@code bytes} field from {@code value} without mutating {@code value}'s
   * position or limit.
   */
  void writeByteBuffer(int wireTag, ByteBuffer value) {
    int len = value.remaining();
    ensureCapacity(10L + len);
    writeVarint32Unchecked(wireTag);
    writeVarint32Unchecked(len);
    if (len > 0) {
      if (value.hasArray()) {
        System.arraycopy(value.array(), value.arrayOffset() + value.position(), buf, pos, len);
      } else {
        value.duplicate().get(buf, pos, len);
      }
      pos += len;
    }
  }

  /** Writes a protobuf {@code bytes} field from a {@link ByteString}. */
  void writeByteString(int wireTag, ByteString value) {
    int len = value.size();
    ensureCapacity(10L + len);
    writeVarint32Unchecked(wireTag);
    writeVarint32Unchecked(len);
    if (len > 0) {
      value.copyTo(buf, pos);
      pos += len;
    }
  }

  /**
   * Decodes a standard RFC 4648 Base64 string directly into the wire buffer as a protobuf {@code
   * bytes} field without allocating an intermediate {@code byte[]}. Falls back to {@link
   * Base64#getDecoder()} on unpadded, non-canonical, or invalid inputs.
   */
  void writeBase64Bytes(int wireTag, String value) {
    int len = value.length();
    if (len == 0) {
      ensureCapacity(6L);
      writeVarint32Unchecked(wireTag);
      buf[pos++] = 0;
      return;
    }
    if ((len & 3) == 0) {
      int pad = 0;
      if (value.charAt(len - 1) == '=') {
        pad = 1;
        if (value.charAt(len - 2) == '=') {
          pad = 2;
        }
      }
      int outLen = (len >> 2) * 3 - pad;
      int savedPos = pos;
      ensureCapacity(10L + outLen);
      writeVarint32Unchecked(wireTag);
      writeVarint32Unchecked(outLen);
      byte[] b = this.buf;
      int p = this.pos;
      int fullLimit = pad > 0 ? len - 4 : len;
      boolean ok = true;
      for (int i = 0; i < fullLimit; i += 4) {
        char c0 = value.charAt(i);
        char c1 = value.charAt(i + 1);
        char c2 = value.charAt(i + 2);
        char c3 = value.charAt(i + 3);
        if ((c0 | c1 | c2 | c3) >= 128) {
          ok = false;
          break;
        }
        int b0 = BASE64_DECODE[c0];
        int b1 = BASE64_DECODE[c1];
        int b2 = BASE64_DECODE[c2];
        int b3 = BASE64_DECODE[c3];
        if ((b0 | b1 | b2 | b3) < 0) {
          ok = false;
          break;
        }
        int bits = (b0 << 18) | (b1 << 12) | (b2 << 6) | b3;
        b[p++] = (byte) (bits >> 16);
        b[p++] = (byte) (bits >> 8);
        b[p++] = (byte) bits;
      }
      if (ok && pad > 0) {
        char c0 = value.charAt(fullLimit);
        char c1 = value.charAt(fullLimit + 1);
        if ((c0 | c1) >= 128) {
          ok = false;
        } else {
          int b0 = BASE64_DECODE[c0];
          int b1 = BASE64_DECODE[c1];
          if ((b0 | b1) < 0) {
            ok = false;
          } else if (pad == 2) {
            if ((b1 & 0xF) != 0) {
              ok = false;
            } else {
              b[p++] = (byte) ((b0 << 2) | (b1 >> 4));
            }
          } else {
            char c2 = value.charAt(fullLimit + 2);
            if (c2 >= 128) {
              ok = false;
            } else {
              int b2 = BASE64_DECODE[c2];
              if (b2 < 0 || (b2 & 0x3) != 0) {
                ok = false;
              } else {
                b[p++] = (byte) ((b0 << 2) | (b1 >> 4));
                b[p++] = (byte) ((b1 << 4) | (b2 >> 2));
              }
            }
          }
        }
      }
      if (ok) {
        this.pos = p;
        return;
      }
      this.pos = savedPos;
    }
    writeByteArray(wireTag, Base64.getDecoder().decode(value));
  }

  /**
   * Writes a BigQuery {@code TimestampPicos} submessage whose fields use the standard field numbers
   * {@code 1} ({@code seconds}) and {@code 2} ({@code picoseconds}). Both fields are always emitted
   * (proto2 optional semantics).
   */
  void writeTimestampPicos(int wireTag, long seconds, long picoseconds) {
    // Two 1-byte tags plus at most two 10-byte varints => bodyLen <= 22 (< 128), so 1-byte length.
    int bodyLen = 2 + varint64Size(seconds) + varint64Size(picoseconds);
    ensureCapacity(6L + bodyLen);
    writeVarint32Unchecked(wireTag);
    buf[pos++] = (byte) bodyLen;
    buf[pos++] = (byte) TIMESTAMP_PICOS_SECONDS_TAG;
    writeVarint64Unchecked(seconds);
    buf[pos++] = (byte) TIMESTAMP_PICOS_PICOS_TAG;
    writeVarint64Unchecked(picoseconds);
  }

  /**
   * Writes a {@code TimestampPicos} submessage using explicit precomputed wire tags for the {@code
   * seconds} and {@code picoseconds} fields.
   */
  void writeTimestampPicos(
      int wireTag, int secondsWireTag, int picosecondsWireTag, long seconds, long picoseconds) {
    if (secondsWireTag == TIMESTAMP_PICOS_SECONDS_TAG
        && picosecondsWireTag == TIMESTAMP_PICOS_PICOS_TAG) {
      writeTimestampPicos(wireTag, seconds, picoseconds);
      return;
    }
    int bodyLen =
        varint32Size(secondsWireTag)
            + varint64Size(seconds)
            + varint32Size(picosecondsWireTag)
            + varint64Size(picoseconds);
    ensureCapacity(10L + bodyLen);
    writeVarint32Unchecked(wireTag);
    writeVarint32Unchecked(bodyLen);
    writeVarint32Unchecked(secondsWireTag);
    writeVarint64Unchecked(seconds);
    writeVarint32Unchecked(picosecondsWireTag);
    writeVarint64Unchecked(picoseconds);
  }

  /**
   * Writes a protobuf {@code string} field (UTF-8) with a single-pass ASCII fast path. Unpaired
   * UTF-16 surrogates fall back to {@link StandardCharsets#UTF_8} to match {@code
   * CodedOutputStream}.
   */
  void writeString(int wireTag, String value) {
    int strLen = value.length();
    if (strLen == 0) {
      ensureCapacity(6L);
      writeVarint32Unchecked(wireTag);
      buf[pos++] = 0;
      return;
    }
    int estLenBytes = varint32Size(strLen);
    ensureCapacity(5L + estLenBytes + strLen);
    writeVarint32Unchecked(wireTag);
    int lenPos = pos;
    pos += estLenBytes;
    int start = pos;
    byte[] b = this.buf;
    int p = start;
    int i = 0;
    for (; i < strLen; i++) {
      char c = value.charAt(i);
      if (c >= 0x80) {
        break;
      }
      b[p++] = (byte) c;
    }
    this.pos = p;
    if (i == strLen) {
      writeVarint32At(lenPos, strLen);
      return;
    }
    writeUtf8Tail(value, i, strLen, lenPos, start, estLenBytes);
  }

  private void writeUtf8Tail(
      String value, int index, int strLen, int lenPos, int start, int estLenBytes) {
    // At most 3 UTF-8 bytes per remaining UTF-16 char.
    ensureCapacity((long) (strLen - index) * 3L + 5L);
    byte[] b = this.buf;
    int p = this.pos;
    for (int i = index; i < strLen; i++) {
      char c = value.charAt(i);
      if (c < 0x80) {
        b[p++] = (byte) c;
      } else if (c < 0x800) {
        b[p++] = (byte) (0xC0 | (c >>> 6));
        b[p++] = (byte) (0x80 | (c & 0x3F));
      } else if (c < Character.MIN_SURROGATE || c > Character.MAX_SURROGATE) {
        b[p++] = (byte) (0xE0 | (c >>> 12));
        b[p++] = (byte) (0x80 | ((c >>> 6) & 0x3F));
        b[p++] = (byte) (0x80 | (c & 0x3F));
      } else {
        if (Character.isHighSurrogate(c) && i + 1 < strLen) {
          char low = value.charAt(i + 1);
          if (Character.isLowSurrogate(low)) {
            int cp = Character.toCodePoint(c, low);
            b[p++] = (byte) (0xF0 | (cp >>> 18));
            b[p++] = (byte) (0x80 | ((cp >>> 12) & 0x3F));
            b[p++] = (byte) (0x80 | ((cp >>> 6) & 0x3F));
            b[p++] = (byte) (0x80 | (cp & 0x3F));
            i++;
            continue;
          }
        }
        // Unpaired surrogate: match StandardCharsets.UTF_8 / CodedOutputStream fallback.
        byte[] fallback = value.getBytes(StandardCharsets.UTF_8);
        int actualLen = fallback.length;
        int actualLenBytes = varint32Size(actualLen);
        this.pos = lenPos;
        ensureCapacity((long) actualLenBytes + actualLen);
        writeVarint32Unchecked(actualLen);
        System.arraycopy(fallback, 0, this.buf, this.pos, actualLen);
        this.pos += actualLen;
        return;
      }
    }
    int actualLen = p - start;
    int actualLenBytes = varint32Size(actualLen);
    if (actualLenBytes == estLenBytes) {
      writeVarint32At(lenPos, actualLen);
      this.pos = p;
    } else {
      int shift = actualLenBytes - estLenBytes;
      this.pos = p;
      ensureCapacity(shift);
      System.arraycopy(this.buf, start, this.buf, lenPos + actualLenBytes, actualLen);
      writeVarint32At(lenPos, actualLen);
      this.pos = lenPos + actualLenBytes + actualLen;
    }
  }

  /**
   * Starts a length-delimited submessage field, returning a token to pass to {@link
   * #endSubMessage(int)}. Optimistically reserves 1 byte for lengths under 128 bytes.
   */
  int beginSubMessage(int wireTag) {
    ensureCapacity(6L);
    writeVarint32Unchecked(wireTag);
    int lenPos = pos;
    // Optimistically reserve 1 byte for length (< 128 bytes).
    pos = lenPos + 1;
    return lenPos;
  }

  /**
   * Completes the submessage started by {@link #beginSubMessage(int)}, backpatching the length
   * prefix (and shifting the body in place only when length >= 128 bytes).
   */
  void endSubMessage(int lenPos) {
    int start = lenPos + 1;
    int bodyLen = pos - start;
    if (bodyLen < 128) {
      buf[lenPos] = (byte) bodyLen;
    } else {
      int lenBytes = varint32Size(bodyLen);
      int shift = lenBytes - 1;
      ensureCapacity(shift);
      System.arraycopy(buf, start, buf, lenPos + lenBytes, bodyLen);
      writeVarint32At(lenPos, bodyLen);
      pos = lenPos + lenBytes + bodyLen;
    }
  }

  /** Copies the bytes written so far into an exact-sized {@code byte[]}. */
  byte[] finishToByteArray() {
    if (pos == 0) {
      return EMPTY_BYTES;
    }
    return Arrays.copyOf(buf, pos);
  }
}
