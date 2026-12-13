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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.common.io.BaseEncoding;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link ProtoWireBuffer} verifying wire-format parity with protobuf. */
@RunWith(JUnit4.class)
public class ProtoWireBufferTest {

  @FunctionalInterface
  private interface CodedWriter {
    void write(CodedOutputStream cos) throws IOException;
  }

  private static byte[] encodeWithCodedOutputStream(CodedWriter writer) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    CodedOutputStream cos = CodedOutputStream.newInstance(out);
    writer.write(cos);
    cos.flush();
    return out.toByteArray();
  }

  @Test
  public void testEmptyBufferReturnsEmptyArray() {
    ProtoWireBuffer buf = new ProtoWireBuffer();
    assertEquals(0, buf.size());
    assertArrayEquals(new byte[0], buf.finishToByteArray());
  }

  @Test
  public void testScalarsAndFieldNumberBoundariesParity() throws IOException {
    int[] fieldNumbers = {1, 15, 16, 2047, 2048, 262144, 536870911};
    long[] int64Values = {
      0L,
      1L,
      -1L,
      127L,
      128L,
      -128L,
      Integer.MAX_VALUE,
      Integer.MIN_VALUE,
      Long.MAX_VALUE,
      Long.MIN_VALUE
    };
    int[] int32Values = {0, 1, -1, 127, 128, -128, -719528, Integer.MAX_VALUE, Integer.MIN_VALUE};
    double[] doubleValues = {
      0.0,
      -0.0,
      1.0,
      -1234.5678,
      Double.MAX_VALUE,
      Double.MIN_VALUE,
      Double.POSITIVE_INFINITY,
      Double.NEGATIVE_INFINITY,
      Double.NaN
    };

    ProtoWireBuffer buf = new ProtoWireBuffer();
    for (int fn : fieldNumbers) {
      int varintTag = ProtoWireBuffer.makeTag(fn, WireFormat.WIRETYPE_VARINT);
      int fixed64Tag = ProtoWireBuffer.makeTag(fn, WireFormat.WIRETYPE_FIXED64);
      for (long v : int64Values) {
        buf.writeInt64(varintTag, v);
      }
      for (int v : int32Values) {
        buf.writeInt32(varintTag, v);
      }
      for (double v : doubleValues) {
        buf.writeDouble(fixed64Tag, v);
      }
      buf.writeBool(varintTag, true);
      buf.writeBool(varintTag, false);
    }

    byte[] expected =
        encodeWithCodedOutputStream(
            cos -> {
              for (int fn : fieldNumbers) {
                for (long v : int64Values) {
                  cos.writeInt64(fn, v);
                }
                for (int v : int32Values) {
                  cos.writeInt32(fn, v);
                }
                for (double v : doubleValues) {
                  cos.writeDouble(fn, v);
                }
                cos.writeBool(fn, true);
                cos.writeBool(fn, false);
              }
            });

    assertArrayEquals(expected, buf.finishToByteArray());
  }

  @Test
  public void testStringsAsciiUtf8BoundariesAndUnpairedSurrogatesParity() throws IOException {
    // 100 2-byte chars => UTF-16 length 100 (1-byte varint), UTF-8 length 200 (2-byte varint).
    StringBuilder twoByteCross = new StringBuilder();
    for (int i = 0; i < 100; i++) {
      twoByteCross.append('\u00E9');
    }
    // 7000 3-byte chars => UTF-16 length 7000 (2-byte varint), UTF-8 length 21000 (3-byte varint).
    StringBuilder threeByteCross = new StringBuilder();
    for (int i = 0; i < 7000; i++) {
      threeByteCross.append('\u65E5');
    }
    // Large ASCII > INITIAL_CAPACITY (4 KB) to exercise buffer growth.
    StringBuilder largeAscii = new StringBuilder(10_000);
    for (int i = 0; i < 10_000; i++) {
      largeAscii.append((char) ('a' + (i % 26)));
    }

    String[] strings = {
      "",
      "a",
      "hello, world!",
      twoByteCross.toString(),
      threeByteCross.toString(),
      largeAscii.toString(),
      "emoji \uD83D\uDE80 \uD83C\uDF89 Japanese \u65E5\u672C\u8A9E accent \u00E9",
      // Unpaired surrogates: high at middle, high at end, lone low surrogate.
      "prefix\uD800suffix",
      "trailingHigh\uD83D",
      "loneLow\uDC00end"
    };

    int tag = ProtoWireBuffer.makeTag(3, WireFormat.WIRETYPE_LENGTH_DELIMITED);
    ProtoWireBuffer buf = new ProtoWireBuffer();
    for (String s : strings) {
      buf.writeString(tag, s);
    }

    byte[] expected =
        encodeWithCodedOutputStream(
            cos -> {
              for (String s : strings) {
                cos.writeString(3, s);
              }
            });

    assertArrayEquals(expected, buf.finishToByteArray());
  }

  @Test
  public void testBytesByteArrayByteStringAndByteBufferParity() throws IOException {
    byte[] raw = new byte[200];
    for (int i = 0; i < raw.length; i++) {
      raw[i] = (byte) (i * 13 + 5);
    }

    ByteBuffer heapSlice = ByteBuffer.wrap(raw, 10, 50).slice();
    heapSlice.position(5);
    heapSlice.limit(40);
    int heapPosBefore = heapSlice.position();
    int heapLimitBefore = heapSlice.limit();

    ByteBuffer readOnlyHeap = ByteBuffer.wrap(raw, 20, 30).asReadOnlyBuffer();
    readOnlyHeap.position(25);
    int roPosBefore = readOnlyHeap.position();
    int roLimitBefore = readOnlyHeap.limit();

    ByteBuffer direct = ByteBuffer.allocateDirect(64);
    direct.put(raw, 0, 64);
    direct.flip();
    direct.position(8);
    direct.limit(52);
    int directPosBefore = direct.position();
    int directLimitBefore = direct.limit();

    ByteBuffer emptyDirect = ByteBuffer.allocateDirect(0);

    int tag = ProtoWireBuffer.makeTag(5, WireFormat.WIRETYPE_LENGTH_DELIMITED);
    ProtoWireBuffer buf = new ProtoWireBuffer();
    buf.writeByteArray(tag, new byte[0]);
    buf.writeByteArray(tag, raw);
    buf.writeByteArray(tag, raw, 17, 33);
    buf.writeByteString(tag, ByteString.EMPTY);
    buf.writeByteString(tag, ByteString.copyFrom(raw, 5, 45));
    buf.writeByteBuffer(tag, heapSlice);
    buf.writeByteBuffer(tag, readOnlyHeap);
    buf.writeByteBuffer(tag, direct);
    buf.writeByteBuffer(tag, emptyDirect);

    // Caller ByteBuffer positions and limits must remain untouched.
    assertEquals(heapPosBefore, heapSlice.position());
    assertEquals(heapLimitBefore, heapSlice.limit());
    assertEquals(roPosBefore, readOnlyHeap.position());
    assertEquals(roLimitBefore, readOnlyHeap.limit());
    assertEquals(directPosBefore, direct.position());
    assertEquals(directLimitBefore, direct.limit());

    byte[] expected =
        encodeWithCodedOutputStream(
            cos -> {
              cos.writeByteArray(5, new byte[0]);
              cos.writeByteArray(5, raw);
              cos.writeByteArray(5, raw, 17, 33);
              cos.writeBytes(5, ByteString.EMPTY);
              cos.writeBytes(5, ByteString.copyFrom(raw, 5, 45));
              cos.writeBytes(5, ByteString.copyFrom(heapSlice.duplicate()));
              cos.writeBytes(5, ByteString.copyFrom(readOnlyHeap.duplicate()));
              cos.writeBytes(5, ByteString.copyFrom(direct.duplicate()));
              cos.writeBytes(5, ByteString.EMPTY);
            });

    assertArrayEquals(expected, buf.finishToByteArray());

    assertThrows(IndexOutOfBoundsException.class, () -> buf.writeByteArray(tag, raw, -1, 5));
    assertThrows(IndexOutOfBoundsException.class, () -> buf.writeByteArray(tag, raw, 0, -1));
    assertThrows(
        IndexOutOfBoundsException.class, () -> buf.writeByteArray(tag, raw, raw.length - 2, 5));
  }

  @Test
  public void testBase64DirectDecodingParityAndErrorRollback() throws IOException {
    int tag = ProtoWireBuffer.makeTag(7, WireFormat.WIRETYPE_LENGTH_DELIMITED);
    int[] lengths = {0, 1, 2, 3, 4, 5, 15, 16, 17, 63, 64, 65, 256, 5000};
    for (int len : lengths) {
      byte[] raw = new byte[len];
      for (int i = 0; i < len; i++) {
        raw[i] = (byte) ((i * 31 + 7) & 0xFF);
      }
      byte[] expected = encodeWithCodedOutputStream(cos -> cos.writeByteArray(7, raw));

      // Standard padded Base64 (fast path).
      String padded = BaseEncoding.base64().encode(raw);
      ProtoWireBuffer buf = new ProtoWireBuffer();
      buf.writeBase64Bytes(tag, padded);
      assertArrayEquals("padded len=" + len, expected, buf.finishToByteArray());

      // Unpadded Base64 (fallback path).
      String unpadded = BaseEncoding.base64().omitPadding().encode(raw);
      buf.reset();
      buf.writeBase64Bytes(tag, unpadded);
      assertArrayEquals("unpadded len=" + len, expected, buf.finishToByteArray());
    }

    // Invalid Base64 throws IllegalArgumentException and leaves buffer cursor cleanly rolled back.
    ProtoWireBuffer buf = new ProtoWireBuffer();
    int intTag = ProtoWireBuffer.makeTag(1, WireFormat.WIRETYPE_VARINT);
    buf.writeInt64(intTag, 42L);
    int sizeBeforeError = buf.size();
    for (String bad : new String[] {"not!base64!", "A", "====", "QUJ\u00E9"}) {
      assertThrows(bad, IllegalArgumentException.class, () -> buf.writeBase64Bytes(tag, bad));
      assertEquals(sizeBeforeError, buf.size());
    }
    assertArrayEquals(
        encodeWithCodedOutputStream(cos -> cos.writeInt64(1, 42L)), buf.finishToByteArray());
  }

  @Test
  public void testTimestampPicosStandardAndCustomFieldNumbersParity() throws IOException {
    long[][] cases = {
      {0L, 0L},
      {1705314645L, 123456789012L},
      {-1L, 999999999999L},
      {Long.MIN_VALUE, 0L},
      {Long.MAX_VALUE, 999999999999L}
    };

    int outerTag = ProtoWireBuffer.makeTag(4, WireFormat.WIRETYPE_LENGTH_DELIMITED);
    int customSecTag = ProtoWireBuffer.makeTag(20, WireFormat.WIRETYPE_VARINT);
    int customPicosTag = ProtoWireBuffer.makeTag(21, WireFormat.WIRETYPE_VARINT);

    ProtoWireBuffer buf = new ProtoWireBuffer();
    for (long[] tc : cases) {
      buf.writeTimestampPicos(outerTag, tc[0], tc[1]);
      buf.writeTimestampPicos(
          outerTag,
          ProtoWireBuffer.makeTag(1, WireFormat.WIRETYPE_VARINT),
          ProtoWireBuffer.makeTag(2, WireFormat.WIRETYPE_VARINT),
          tc[0],
          tc[1]);
      buf.writeTimestampPicos(outerTag, customSecTag, customPicosTag, tc[0], tc[1]);
    }

    byte[] expected =
        encodeWithCodedOutputStream(
            cos -> {
              for (long[] tc : cases) {
                byte[] stdBody =
                    encodeWithCodedOutputStream(
                        inner -> {
                          inner.writeInt64(1, tc[0]);
                          inner.writeInt64(2, tc[1]);
                        });
                cos.writeByteArray(4, stdBody);
                cos.writeByteArray(4, stdBody);

                byte[] customBody =
                    encodeWithCodedOutputStream(
                        inner -> {
                          inner.writeInt64(20, tc[0]);
                          inner.writeInt64(21, tc[1]);
                        });
                cos.writeByteArray(4, customBody);
              }
            });

    assertArrayEquals(expected, buf.finishToByteArray());
  }

  @Test
  public void testNestedSubMessagesEmptyBoundaryAndMultiLevelParity() throws IOException {
    int outerTag = ProtoWireBuffer.makeTag(10, WireFormat.WIRETYPE_LENGTH_DELIMITED);
    int midTag = ProtoWireBuffer.makeTag(2, WireFormat.WIRETYPE_LENGTH_DELIMITED);
    int innerStrTag = ProtoWireBuffer.makeTag(1, WireFormat.WIRETYPE_LENGTH_DELIMITED);
    int innerIntTag = ProtoWireBuffer.makeTag(3, WireFormat.WIRETYPE_VARINT);

    // Lengths chosen so inner body spans empty (0), <128 (1-byte varint), ==127, ==128 (2-byte),
    // and >16384 (3-byte varint).
    String s125 = repeat('a', 125); // 1 (tag) + 1 (len) + 125 = 127 bytes
    String s126 = repeat('b', 126); // 1 (tag) + 1 (len) + 126 = 128 bytes
    String s20k = repeat('c', 20_000); // > 16384 bytes => 3-byte varint length shift

    ProtoWireBuffer buf = new ProtoWireBuffer();
    // 1) Empty submessage
    int t0 = buf.beginSubMessage(outerTag);
    buf.endSubMessage(t0);

    // 2) Exact 127-byte body (no shift)
    int t1 = buf.beginSubMessage(outerTag);
    buf.writeString(innerStrTag, s125);
    buf.endSubMessage(t1);

    // 3) Exact 128-byte body (1 -> 2 byte length shift)
    int t2 = buf.beginSubMessage(outerTag);
    buf.writeString(innerStrTag, s126);
    buf.endSubMessage(t2);

    // 4) 3-level nested message with large >16KB sibling
    int tOuter = buf.beginSubMessage(outerTag);
    int tMid1 = buf.beginSubMessage(midTag);
    buf.writeString(innerStrTag, "small");
    buf.writeInt64(innerIntTag, -99L);
    buf.endSubMessage(tMid1);
    int tMid2 = buf.beginSubMessage(midTag);
    buf.writeString(innerStrTag, s20k);
    buf.endSubMessage(tMid2);
    buf.endSubMessage(tOuter);

    byte[] actual = buf.finishToByteArray();

    byte[] expected =
        encodeWithCodedOutputStream(
            cos -> {
              cos.writeByteArray(10, new byte[0]);
              cos.writeByteArray(10, encodeWithCodedOutputStream(c -> c.writeString(1, s125)));
              cos.writeByteArray(10, encodeWithCodedOutputStream(c -> c.writeString(1, s126)));
              byte[] mid1 =
                  encodeWithCodedOutputStream(
                      c -> {
                        c.writeString(1, "small");
                        c.writeInt64(3, -99L);
                      });
              byte[] mid2 = encodeWithCodedOutputStream(c -> c.writeString(1, s20k));
              byte[] outer =
                  encodeWithCodedOutputStream(
                      c -> {
                        c.writeByteArray(2, mid1);
                        c.writeByteArray(2, mid2);
                      });
              cos.writeByteArray(10, outer);
            });

    assertArrayEquals(expected, actual);
  }

  @Test
  public void testPoolReuseResetAndOversizedDiscard() {
    ProtoWireBuffer first = ProtoWireBuffer.acquire();
    try {
      first.writeString(ProtoWireBuffer.makeTag(1, WireFormat.WIRETYPE_LENGTH_DELIMITED), "hello");
      assertTrue(first.size() > 0);
    } finally {
      first.release();
    }

    ProtoWireBuffer second = ProtoWireBuffer.acquire();
    try {
      assertSame(first, second);
      assertEquals(0, second.size());

      // Grow past MAX_POOLED_CAPACITY so release() discards the oversized buffer.
      byte[] huge = new byte[ProtoWireBuffer.MAX_POOLED_CAPACITY + 1024];
      second.writeByteArray(ProtoWireBuffer.makeTag(1, WireFormat.WIRETYPE_LENGTH_DELIMITED), huge);
      assertTrue(second.capacity() > ProtoWireBuffer.MAX_POOLED_CAPACITY);
    } finally {
      second.release();
    }

    ProtoWireBuffer third = ProtoWireBuffer.acquire();
    try {
      assertNotSame(second, third);
      assertEquals(0, third.size());
      assertTrue(third.capacity() <= ProtoWireBuffer.MAX_POOLED_CAPACITY);
    } finally {
      third.release();
    }
  }

  @Test
  public void testConcurrentPoolSafetyWithOversizedPayloads() throws Exception {
    String hugePrefix = repeat('z', ProtoWireBuffer.MAX_POOLED_CAPACITY + 4096);
    int strTag = ProtoWireBuffer.makeTag(1, WireFormat.WIRETYPE_LENGTH_DELIMITED);
    int idTag = ProtoWireBuffer.makeTag(2, WireFormat.WIRETYPE_VARINT);

    int numThreads = 16;
    int itersPerThread = 400;
    ExecutorService executor = Executors.newFixedThreadPool(numThreads);
    try {
      List<Callable<Void>> tasks = new ArrayList<>(numThreads);
      for (int t = 0; t < numThreads; t++) {
        final int tid = t;
        tasks.add(
            () -> {
              for (int i = 0; i < itersPerThread; i++) {
                String expectedStr =
                    (i % 100 == 0) ? (hugePrefix + tid + "_" + i) : ("msg_" + tid + "_" + i);
                long expectedId = tid * 10_000L + i;
                byte[] encoded;
                ProtoWireBuffer writer = ProtoWireBuffer.acquire();
                try {
                  writer.writeString(strTag, expectedStr);
                  writer.writeInt64(idTag, expectedId);
                  encoded = writer.finishToByteArray();
                } finally {
                  writer.release();
                }

                CodedInputStream in = CodedInputStream.newInstance(encoded);
                assertEquals(strTag, in.readTag());
                assertEquals(expectedStr, in.readString());
                assertEquals(idTag, in.readTag());
                assertEquals(expectedId, in.readInt64());
                assertEquals(0, in.readTag());
              }
              return null;
            });
      }
      for (Future<Void> f : executor.invokeAll(tasks)) {
        f.get();
      }
      assertTrue(ProtoWireBuffer.POOL.pooledCount() <= ProtoWireBuffer.POOL.slotCount());
    } finally {
      executor.shutdownNow();
    }
  }

  private static String repeat(char c, int count) {
    byte[] bytes = new byte[count];
    java.util.Arrays.fill(bytes, (byte) c);
    return new String(bytes, StandardCharsets.US_ASCII);
  }
}
