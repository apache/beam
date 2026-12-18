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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.beam.sdk.util.VarInt;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Direct unit tests for {@link RowWireCodec} edge cases, pools, containers, and sizing. */
@RunWith(JUnit4.class)
public class RowWireCodecTest {

  /** InputStream delivering at most 1 byte per read and returning 0 from skip(). */
  private static final class TrickleInputStream extends InputStream {
    private final byte[] data;
    private int idx;

    TrickleInputStream(byte[] data) {
      this.data = data;
    }

    @Override
    public int read() {
      return idx < data.length ? (data[idx++] & 0xFF) : -1;
    }

    @Override
    public int read(byte[] b, int off, int len) {
      if (len == 0) {
        return 0;
      }
      if (idx >= data.length) {
        return -1;
      }
      b[off] = data[idx++];
      return 1;
    }

    @Override
    public long skip(long n) {
      return 0;
    }
  }

  private static <T> Iterable<T> plainIterable(List<T> items) {
    return new Iterable<T>() {
      @Override
      public Iterator<T> iterator() {
        return items.iterator();
      }
    };
  }

  @Test
  public void testRefScratchPoolAcquireReleaseAndOversized() {
    RowWireCodec.RefScratchPool pool = RowWireCodec.refScratchPool();
    assertSame(pool, RowWireCodec.refScratchPool());

    @Nullable Object[] small = pool.acquire(4);
    small[0] = "retained";
    pool.release(small, 1);
    @Nullable Object[] reused = pool.acquire(4);
    assertSame(small, reused);
    assertNull(reused[0]);

    // Asking for a larger buffer than pooled allocates a fresh one.
    pool.release(reused, 0);
    @Nullable Object[] bigger = pool.acquire(16);
    assertNotSame(reused, bigger);
    assertTrue(bigger.length >= 16);

    // Oversized (> 512) arrays are not pooled.
    @Nullable Object[] huge = pool.acquire(600);
    pool.release(huge, 0);
    assertNotSame(huge, pool.acquire(600));

    // Depth cap (4) drops excess released buffers on both ScratchPool and RefScratchPool.
    List<@Nullable Object[]> refBufs = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      refBufs.add(pool.acquire(4));
    }
    for (@Nullable Object[] b : refBufs) {
      pool.release(b, 0);
    }
    // LIFO stack holds the first 4 released; 5th released buffer was dropped.
    for (int i = 3; i >= 0; i--) {
      assertSame(refBufs.get(i), pool.acquire(4));
    }
    assertNotSame(refBufs.get(4), pool.acquire(4));

    RowWireCodec.ScratchPool bytePool = RowWireCodec.scratchPool();
    assertSame(bytePool, RowWireCodec.scratchPool());
    List<byte[]> byteBufs = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      byteBufs.add(bytePool.acquire());
    }
    for (byte[] b : byteBufs) {
      bytePool.release(b);
    }
    for (int i = 3; i >= 0; i--) {
      assertSame(byteBufs.get(i), bytePool.acquire());
    }
    assertNotSame(byteBufs.get(4), bytePool.acquire());
  }

  @Test
  public void testReadExactSlowSkipExactWriteHeaderAndInvalidBoolean() throws Exception {
    byte[] payload = new byte[700];
    for (int i = 0; i < payload.length; i++) {
      payload[i] = (byte) (i * 31);
    }
    ByteArrayOutputStream framed = new ByteArrayOutputStream();
    VarInt.encode(payload.length, framed);
    framed.write(payload);
    assertArrayEquals(
        payload, RowWireCodec.readBytes(new TrickleInputStream(framed.toByteArray())));

    assertThrows(
        CoderException.class,
        () -> RowWireCodec.readBytes(new TrickleInputStream(new byte[] {5, 1, 2})));

    // skipExact via ByteArrayInputStream, TrickleInputStream, len <= 0, and EOF.
    RowWireCodec.skipExact(new ByteArrayInputStream(payload), 0);
    ByteArrayInputStream bais = new ByteArrayInputStream(payload);
    RowWireCodec.skipExact(bais, 600);
    assertEquals(100, bais.available());

    TrickleInputStream trickle = new TrickleInputStream(payload);
    RowWireCodec.skipExact(trickle, 600);
    assertEquals(payload[600] & 0xFF, trickle.read());

    assertThrows(
        CoderException.class,
        () -> RowWireCodec.skipExact(new TrickleInputStream(new byte[] {1}), 5));

    // writeHeader with zero and non-zero null masks.
    ByteArrayOutputStream h0 = new ByteArrayOutputStream();
    RowWireCodec.writeHeader(3, 0L, h0);
    assertArrayEquals(new byte[] {3, 0}, h0.toByteArray());

    ByteArrayOutputStream h1 = new ByteArrayOutputStream();
    RowWireCodec.writeHeader(10, 0x102L, h1);
    assertArrayEquals(new byte[] {10, 2, 0x02, 0x01}, h1.toByteArray());

    // Invalid boolean byte.
    assertThrows(
        IOException.class,
        () -> RowWireCodec.readBoolean(new ByteArrayInputStream(new byte[] {2})));
    assertThrows(
        IOException.class, () -> RowWireCodec.readBoolean(new ByteArrayInputStream(new byte[0])));
  }

  @Test
  public void testVarIntAndVarLongFullRangesAndErrors() throws Exception {
    int[] ints = {
      0,
      1,
      127,
      128,
      16_383,
      16_384,
      (1 << 21) - 1,
      1 << 21,
      (1 << 28) - 1,
      1 << 28,
      Integer.MAX_VALUE,
      -1,
      Integer.MIN_VALUE
    };
    for (int v : ints) {
      ByteArrayOutputStream bos = new ByteArrayOutputStream();
      RowWireCodec.writeVarInt(v, bos);
      assertEquals(v, RowWireCodec.readVarInt(new ByteArrayInputStream(bos.toByteArray())));
      assertEquals(VarInt.getLength(v), bos.size());
    }
    // Truncated VarInt at every length 0..4 and invalid 5th byte overflow.
    assertThrows(
        IOException.class, () -> RowWireCodec.readVarInt(new ByteArrayInputStream(new byte[0])));
    assertThrows(
        IOException.class,
        () -> RowWireCodec.readVarInt(new ByteArrayInputStream(new byte[] {(byte) 0x80})));
    assertThrows(
        IOException.class,
        () ->
            RowWireCodec.readVarInt(
                new ByteArrayInputStream(new byte[] {(byte) 0x80, (byte) 0x80})));
    assertThrows(
        IOException.class,
        () ->
            RowWireCodec.readVarInt(
                new ByteArrayInputStream(new byte[] {(byte) 0x80, (byte) 0x80, (byte) 0x80})));
    assertThrows(
        IOException.class,
        () ->
            RowWireCodec.readVarInt(
                new ByteArrayInputStream(
                    new byte[] {(byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80})));
    assertThrows(
        IOException.class,
        () ->
            RowWireCodec.readVarInt(
                new ByteArrayInputStream(
                    new byte[] {(byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80})));
    assertThrows(
        IOException.class,
        () ->
            RowWireCodec.readVarInt(
                new ByteArrayInputStream(
                    new byte[] {(byte) 0x80, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x10})));

    long[] longs = {
      0L,
      127L,
      128L,
      1L << 14,
      1L << 21,
      1L << 28,
      1L << 35,
      1L << 42,
      1L << 49,
      1L << 56,
      Long.MAX_VALUE,
      -1L,
      Long.MIN_VALUE
    };
    byte[] scratch = RowWireCodec.scratchPool().acquire();
    try {
      for (long v : longs) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        int pos = RowWireCodec.packVarLong(v, scratch, 0, bos);
        RowWireCodec.flush(scratch, pos, bos);
        assertEquals(v, RowWireCodec.readVarLong(new ByteArrayInputStream(bos.toByteArray())));
      }
    } finally {
      RowWireCodec.scratchPool().release(scratch);
    }
    // Truncated and overflowing VarLong.
    byte[] badLong = new byte[10];
    Arrays.fill(badLong, (byte) 0x80);
    assertThrows(
        IOException.class, () -> RowWireCodec.readVarLong(new ByteArrayInputStream(badLong)));
    badLong[9] = 0x02;
    assertThrows(
        IOException.class, () -> RowWireCodec.readVarLong(new ByteArrayInputStream(badLong)));
    for (int trunc = 0; trunc < 10; trunc++) {
      byte[] t = Arrays.copyOf(badLong, trunc);
      assertThrows(IOException.class, () -> RowWireCodec.readVarLong(new ByteArrayInputStream(t)));
    }
  }

  @Test
  public void testStringsBytesAndDecimalsEdgeCases() throws Exception {
    byte[] buf = RowWireCodec.scratchPool().acquire();
    try {
      StringBuilder longAscii = new StringBuilder();
      StringBuilder longUtf8 = new StringBuilder();
      for (int i = 0; i < 600; i++) {
        longAscii.append('a');
        longUtf8.append('\u4e2d');
      }
      String[] samples = {
        "",
        "hello",
        "caf\u00e9", // 2-byte UTF-8
        "\u4e2d\u6587", // 3-byte UTF-8
        "a\uD83D\uDE00b", // 4-byte surrogate pair
        longAscii.toString(), // > SCRATCH_SIZE ASCII
        longUtf8.toString(), // > SCRATCH_SIZE multi-byte
      };
      for (String s : samples) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        int pos = RowWireCodec.packString(s, buf, 0, bos);
        RowWireCodec.flush(buf, pos, bos);
        byte[] encoded = bos.toByteArray();
        assertEquals(encoded.length, RowWireCodec.sizeOfString(s));
        assertEquals(s, RowWireCodec.readString(new ByteArrayInputStream(encoded), buf));
      }
      // Unpaired surrogate falls back to String.getBytes(UTF_8).
      String lone = "x\uD800y";
      ByteArrayOutputStream loneOut = new ByteArrayOutputStream();
      int lonePos = RowWireCodec.packString(lone, buf, 0, loneOut);
      RowWireCodec.flush(buf, lonePos, loneOut);
      assertEquals(
          new String(lone.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8),
          RowWireCodec.readString(new ByteArrayInputStream(loneOut.toByteArray()), buf));
      assertEquals(loneOut.size(), RowWireCodec.sizeOfString(lone));

      // Negative encoded string length & null string.
      ByteArrayOutputStream negStr = new ByteArrayOutputStream();
      VarInt.encode(-1, negStr);
      assertThrows(
          CoderException.class,
          () -> RowWireCodec.readString(new ByteArrayInputStream(negStr.toByteArray()), buf));
      assertThrows(
          CoderException.class,
          () -> RowWireCodec.packString(null, buf, 0, new ByteArrayOutputStream()));

      // Bytes: empty (including at pos == SCRATCH_SIZE), small, oversized (>
      // MAX_INLINE_BYTES_FAST).
      byte[] large = new byte[650];
      Arrays.fill(large, (byte) 0x5A);
      for (byte[] data : new byte[][] {new byte[0], new byte[] {1, 2, 3}, large}) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        int pos = RowWireCodec.packBytes(data, buf, 0, bos);
        RowWireCodec.flush(buf, pos, bos);
        assertArrayEquals(
            data, RowWireCodec.readBytes(new ByteArrayInputStream(bos.toByteArray())));
      }
      // Pack empty bytes and large bytes when buffer is near/at limit.
      ByteArrayOutputStream flushEmpty = new ByteArrayOutputStream();
      int pEmpty = RowWireCodec.packBytes(new byte[0], buf, buf.length, flushEmpty);
      RowWireCodec.flush(buf, pEmpty, flushEmpty);
      assertEquals(buf.length + 1, flushEmpty.size());
      ByteArrayOutputStream flushLarge = new ByteArrayOutputStream();
      int pLarge = RowWireCodec.packBytes(large, buf, buf.length - 10, flushLarge);
      RowWireCodec.flush(buf, pLarge, flushLarge);
      assertTrue(flushLarge.size() > buf.length + large.length - 10);

      assertThrows(
          CoderException.class,
          () -> RowWireCodec.packBytes(null, buf, 0, new ByteArrayOutputStream()));
      assertThrows(
          CoderException.class,
          () -> RowWireCodec.readBytes(new ByteArrayInputStream(negStr.toByteArray())));

      // BigDecimal: zero, small, negative, and huge magnitude.
      BigDecimal hugeDec = new BigDecimal(new BigInteger(1, large), 12);
      for (BigDecimal bd :
          new BigDecimal[] {
            BigDecimal.ZERO,
            new BigDecimal("12345.6789"),
            new BigDecimal("-999999999999.01"),
            hugeDec
          }) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        int pos = RowWireCodec.packDecimal(bd, buf, 0, bos);
        RowWireCodec.flush(buf, pos, bos);
        assertEquals(bos.size(), RowWireCodec.sizeOfDecimal(bd));
        assertEquals(
            bd, RowWireCodec.readDecimal(new ByteArrayInputStream(bos.toByteArray()), buf));
      }
      assertThrows(
          NullPointerException.class,
          () -> RowWireCodec.packDecimal(null, buf, 0, new ByteArrayOutputStream()));
    } finally {
      RowWireCodec.scratchPool().release(buf);
    }
  }

  @Test
  public void testLogicalTypesAndTwoFieldHeaderValidation() throws Exception {
    byte[] buf = RowWireCodec.scratchPool().acquire();
    try {
      LocalDate ld = LocalDate.of(2026, 8, 9);
      LocalTime lt = LocalTime.of(10, 11, 12, 345_000_000);
      LocalDateTime ldt = LocalDateTime.of(ld, lt);
      UUID uuid = UUID.randomUUID();
      Instant micros = Instant.ofEpochSecond(1_700_000_000L, 123_456_000);
      Instant nanos = Instant.ofEpochSecond(1_700_000_000L, 123_456_789);
      Duration dur = Duration.ofSeconds(42L, 999);

      // pack* null errors.
      ByteArrayOutputStream sink = new ByteArrayOutputStream();
      assertThrows(CoderException.class, () -> RowWireCodec.packLocalDate(null, buf, 0, sink));
      assertThrows(CoderException.class, () -> RowWireCodec.packLocalTime(null, buf, 0, sink));
      assertThrows(CoderException.class, () -> RowWireCodec.packLocalDateTime(null, buf, 0, sink));
      assertThrows(CoderException.class, () -> RowWireCodec.packUuid(null, buf, 0, sink));
      assertThrows(CoderException.class, () -> RowWireCodec.packMicrosInstant(null, buf, 0, sink));
      assertThrows(CoderException.class, () -> RowWireCodec.packNanosInstant(null, buf, 0, sink));
      assertThrows(CoderException.class, () -> RowWireCodec.packNanosDuration(null, buf, 0, sink));
      assertThrows(AssertionError.class, () -> RowWireCodec.packMicrosInstant(nanos, buf, 0, sink));
      assertThrows(AssertionError.class, () -> RowWireCodec.writeMicrosInstant(nanos, sink));

      // pack* + read* round-trips and sizeOf* checks.
      ByteArrayOutputStream bos = new ByteArrayOutputStream();
      int pos = RowWireCodec.packLocalDate(ld, buf, 0, bos);
      pos = RowWireCodec.packLocalTime(lt, buf, pos, bos);
      pos = RowWireCodec.packLocalDateTime(ldt, buf, pos, bos);
      pos = RowWireCodec.packUuid(uuid, buf, pos, bos);
      pos = RowWireCodec.packMicrosInstant(micros, buf, pos, bos);
      pos = RowWireCodec.packNanosInstant(nanos, buf, pos, bos);
      pos = RowWireCodec.packNanosDuration(dur, buf, pos, bos);
      RowWireCodec.flush(buf, pos, bos);
      long expectedSize =
          RowWireCodec.sizeOfLocalDate(ld)
              + RowWireCodec.sizeOfLocalTime(lt)
              + RowWireCodec.sizeOfLocalDateTime(ldt)
              + RowWireCodec.sizeOfUuid(uuid)
              + RowWireCodec.sizeOfMicrosInstant(micros)
              + RowWireCodec.sizeOfNanosInstant(nanos)
              + RowWireCodec.sizeOfNanosDuration(dur);
      assertEquals(expectedSize, bos.size());
      ByteArrayInputStream bis = new ByteArrayInputStream(bos.toByteArray());
      assertEquals(ld, RowWireCodec.readLocalDate(bis));
      assertEquals(lt, RowWireCodec.readLocalTime(bis));
      assertEquals(ldt, RowWireCodec.readLocalDateTime(bis));
      assertEquals(uuid, RowWireCodec.readUuid(bis));
      assertEquals(micros, RowWireCodec.readMicrosInstant(bis));
      assertEquals(nanos, RowWireCodec.readNanosInstant(bis));
      assertEquals(dur, RowWireCodec.readNanosDuration(bis));

      // Timestamp non-divisible nanos + corrupted negative/excessive subseconds.
      assertThrows(
          IllegalStateException.class,
          () -> RowWireCodec.writeTimestamp(Instant.ofEpochSecond(1L, 123), 3, sink));
      ByteArrayOutputStream negSub = new ByteArrayOutputStream();
      negSub.write(new byte[] {2, 0, 1});
      VarInt.encode(-1, negSub);
      assertThrows(
          IllegalArgumentException.class,
          () -> RowWireCodec.readTimestamp(6, new ByteArrayInputStream(negSub.toByteArray())));
      ByteArrayOutputStream hugeSub = new ByteArrayOutputStream();
      hugeSub.write(new byte[] {2, 0, 1});
      VarInt.encode(2_000_000, hugeSub);
      assertThrows(
          IllegalArgumentException.class,
          () -> RowWireCodec.readTimestamp(6, new ByteArrayInputStream(hugeSub.toByteArray())));

      // expectTwoNonNullFields / checkTwoFieldNullBitmap error and evolved-header paths.
      assertThrows(
          CoderException.class, () -> RowWireCodec.readUuid(new ByteArrayInputStream(new byte[0])));
      assertThrows(
          CoderException.class,
          () -> RowWireCodec.readUuid(new ByteArrayInputStream(new byte[] {2})));
      assertThrows(
          CoderException.class,
          () -> RowWireCodec.readUuid(new ByteArrayInputStream(new byte[] {2, 1})));
      // Missing required field bit set: UUID -> IllegalStateException, DateTime ->
      // IllegalArgumentException.
      assertThrows(
          IllegalStateException.class,
          () -> RowWireCodec.readUuid(new ByteArrayInputStream(new byte[] {2, 2, 0x01, 0x00})));
      assertThrows(
          IllegalArgumentException.class,
          () -> RowWireCodec.readLocalDateTime(new ByteArrayInputStream(new byte[] {2, 1, 0x02})));
      // Field count < 2: UUID -> IllegalStateException, DateTime -> IllegalArgumentException.
      assertThrows(
          IllegalStateException.class,
          () -> RowWireCodec.readUuid(new ByteArrayInputStream(new byte[] {1, 0})));
      assertThrows(
          IllegalArgumentException.class,
          () -> RowWireCodec.readLocalDateTime(new ByteArrayInputStream(new byte[] {1, 0})));
      // Negative null bitmap length.
      ByteArrayOutputStream negNullLen = new ByteArrayOutputStream();
      negNullLen.write(2);
      VarInt.encode(-1, negNullLen);
      assertThrows(
          CoderException.class,
          () -> RowWireCodec.readUuid(new ByteArrayInputStream(negNullLen.toByteArray())));
      // Field count == 3 with null byte 0x04 (only field 2 null) succeeds reading first 2 fields.
      ByteArrayOutputStream evolved = new ByteArrayOutputStream();
      evolved.write(new byte[] {3, 1, 0x04});
      VarInt.encode(uuid.getMostSignificantBits(), evolved);
      VarInt.encode(uuid.getLeastSignificantBits(), evolved);
      assertEquals(uuid, RowWireCodec.readUuid(new ByteArrayInputStream(evolved.toByteArray())));
    } finally {
      RowWireCodec.scratchPool().release(buf);
    }
  }

  @Test
  public void testContainersIterablesChunkedDecodeMapsAndSizing() throws Exception {
    byte[] buf = RowWireCodec.scratchPool().acquire();
    try {
      List<String> strs = Arrays.asList("a", "b");
      Set<String> strSet = new LinkedHashSet<>(strs);
      List<Integer> ints = Arrays.asList(1, 200);
      Set<Integer> intSet = new LinkedHashSet<>(ints);
      List<Long> longs = Arrays.asList(10L, 20_000L);
      Set<Long> longSet = new LinkedHashSet<>(longs);
      List<Double> doubles = Arrays.asList(1.5, 2.5);
      Set<Double> doubleSet = new LinkedHashSet<>(doubles);

      // RandomAccess + non-RandomAccess Collection + empty + plain Iterable fallback.
      for (Collection<String> c : Arrays.asList(strs, strSet, Collections.<String>emptyList())) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        int p = RowWireCodec.packStringCollection(c, buf, 0, bos);
        RowWireCodec.flush(buf, p, bos);
        assertEquals(bos.size(), RowWireCodec.sizeOfStringCollection(c));
        assertEquals(
            new ArrayList<>(c),
            RowWireCodec.readStringList(new ByteArrayInputStream(bos.toByteArray()), buf));
      }
      ByteArrayOutputStream strIterOut = new ByteArrayOutputStream();
      int sp =
          RowWireCodec.packStringIterable(
              plainIterable(strs), buf, 0, strIterOut, IterableCoder.of(StringUtf8Coder.of()));
      RowWireCodec.flush(buf, sp, strIterOut);
      assertEquals(
          strs,
          RowWireCodec.readStringList(new ByteArrayInputStream(strIterOut.toByteArray()), buf));

      for (Collection<Integer> c : Arrays.asList(ints, intSet, Collections.<Integer>emptyList())) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        int p = RowWireCodec.packInt32Collection(c, buf, 0, bos);
        RowWireCodec.flush(buf, p, bos);
        assertEquals(bos.size(), RowWireCodec.sizeOfInt32Collection(c));
        assertEquals(
            new ArrayList<>(c),
            RowWireCodec.readInt32List(new ByteArrayInputStream(bos.toByteArray()), buf));
      }
      ByteArrayOutputStream intIterOut = new ByteArrayOutputStream();
      int ip =
          RowWireCodec.packInt32Iterable(
              plainIterable(ints), buf, 0, intIterOut, IterableCoder.of(VarIntCoder.of()));
      RowWireCodec.flush(buf, ip, intIterOut);
      assertEquals(
          ints,
          RowWireCodec.readInt32List(new ByteArrayInputStream(intIterOut.toByteArray()), buf));

      for (Collection<Long> c : Arrays.asList(longs, longSet, Collections.<Long>emptyList())) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        int p = RowWireCodec.packInt64Collection(c, buf, 0, bos);
        RowWireCodec.flush(buf, p, bos);
        assertEquals(bos.size(), RowWireCodec.sizeOfInt64Collection(c));
        assertEquals(
            new ArrayList<>(c),
            RowWireCodec.readInt64List(new ByteArrayInputStream(bos.toByteArray()), buf));
      }
      ByteArrayOutputStream longIterOut = new ByteArrayOutputStream();
      int lp =
          RowWireCodec.packInt64Iterable(
              plainIterable(longs), buf, 0, longIterOut, IterableCoder.of(VarLongCoder.of()));
      RowWireCodec.flush(buf, lp, longIterOut);
      assertEquals(
          longs,
          RowWireCodec.readInt64List(new ByteArrayInputStream(longIterOut.toByteArray()), buf));

      for (Collection<Double> c :
          Arrays.asList(doubles, doubleSet, Collections.<Double>emptyList())) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        int p = RowWireCodec.packDoubleCollection(c, buf, 0, bos);
        RowWireCodec.flush(buf, p, bos);
        assertEquals(bos.size(), RowWireCodec.sizeOfDoubleCollection(c));
        assertEquals(
            new ArrayList<>(c),
            RowWireCodec.readDoubleList(new ByteArrayInputStream(bos.toByteArray()), buf));
      }
      ByteArrayOutputStream dblIterOut = new ByteArrayOutputStream();
      int dp =
          RowWireCodec.packDoubleIterable(
              plainIterable(doubles), buf, 0, dblIterOut, IterableCoder.of(DoubleCoder.of()));
      RowWireCodec.flush(buf, dp, dblIterOut);
      assertEquals(
          doubles,
          RowWireCodec.readDoubleList(new ByteArrayInputStream(dblIterOut.toByteArray()), buf));

      // Generic element collection / iterable codecs (Collection fast path + chunked Iterable).
      assertThrows(
          CoderException.class,
          () ->
              RowWireCodec.writeElementCollection(
                  null, StringUtf8Coder.of(), new ByteArrayOutputStream()));
      for (Collection<String> c : Arrays.asList(strs, strSet, Collections.<String>emptyList())) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        RowWireCodec.writeElementIterable(
            c, StringUtf8Coder.of(), bos, IterableCoder.of(StringUtf8Coder.of()));
        assertEquals(
            new ArrayList<>(c),
            RowWireCodec.readElementList(
                new ByteArrayInputStream(bos.toByteArray()), StringUtf8Coder.of()));
      }
      ByteArrayOutputStream elemIterOut = new ByteArrayOutputStream();
      RowWireCodec.writeElementIterable(
          plainIterable(strs),
          StringUtf8Coder.of(),
          elemIterOut,
          IterableCoder.of(StringUtf8Coder.of()));
      assertEquals(
          strs,
          RowWireCodec.readElementList(
              new ByteArrayInputStream(elemIterOut.toByteArray()), StringUtf8Coder.of()));

      // Non-zero terminator in chunked list throws IllegalStateException.
      ByteArrayOutputStream badChunked = new ByteArrayOutputStream();
      badChunked.write(new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF});
      VarInt.encode(-2L, badChunked);
      assertThrows(
          IllegalStateException.class,
          () ->
              RowWireCodec.readStringList(new ByteArrayInputStream(badChunked.toByteArray()), buf));

      // Null collections and null elements in pack* and sizeOf*.
      ByteArrayOutputStream sink = new ByteArrayOutputStream();
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringCollection(null, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packInt32Collection(null, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packInt64Collection(null, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packDoubleCollection(null, buf, 0, sink));

      List<String> nullStrList = Collections.singletonList(null);
      Set<String> nullStrSet = new LinkedHashSet<>(nullStrList);
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfStringCollection(nullStrList));
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfStringCollection(nullStrSet));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringCollection(nullStrList, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringCollection(nullStrSet, buf, 0, sink));

      List<Integer> nullIntList = Collections.singletonList(null);
      Set<Integer> nullIntSet = new LinkedHashSet<>(nullIntList);
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfInt32Collection(nullIntList));
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfInt32Collection(nullIntSet));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packInt32Collection(nullIntList, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packInt32Collection(nullIntSet, buf, 0, sink));

      List<Long> nullLongList = Collections.singletonList(null);
      Set<Long> nullLongSet = new LinkedHashSet<>(nullLongList);
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfInt64Collection(nullLongList));
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfInt64Collection(nullLongSet));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packInt64Collection(nullLongList, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packInt64Collection(nullLongSet, buf, 0, sink));

      List<Double> nullDblList = Collections.singletonList(null);
      Set<Double> nullDblSet = new LinkedHashSet<>(nullDblList);
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfDoubleCollection(nullDblList));
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfDoubleCollection(nullDblSet));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packDoubleCollection(nullDblList, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packDoubleCollection(nullDblSet, buf, 0, sink));

      // Maps: null map, null key, null value for all 4 specialized map codecs.
      assertThrows(CoderException.class, () -> RowWireCodec.packStringLongMap(null, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringStringMap(null, buf, 0, sink));
      assertThrows(CoderException.class, () -> RowWireCodec.packStringIntMap(null, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringDoubleMap(null, buf, 0, sink));

      Map<String, Long> slNullKey = new HashMap<>();
      slNullKey.put(null, 1L);
      Map<String, Long> slNullVal = new HashMap<>();
      slNullVal.put("k", null);
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfStringLongMap(slNullKey));
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfStringLongMap(slNullVal));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringLongMap(slNullKey, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringLongMap(slNullVal, buf, 0, sink));

      Map<String, String> ssNullKey = new HashMap<>();
      ssNullKey.put(null, "v");
      Map<String, String> ssNullVal = new HashMap<>();
      ssNullVal.put("k", null);
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfStringStringMap(ssNullKey));
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfStringStringMap(ssNullVal));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringStringMap(ssNullKey, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringStringMap(ssNullVal, buf, 0, sink));

      Map<String, Integer> siNullKey = new HashMap<>();
      siNullKey.put(null, 1);
      Map<String, Integer> siNullVal = new HashMap<>();
      siNullVal.put("k", null);
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfStringIntMap(siNullKey));
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfStringIntMap(siNullVal));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringIntMap(siNullKey, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringIntMap(siNullVal, buf, 0, sink));

      Map<String, Double> sdNullKey = new HashMap<>();
      sdNullKey.put(null, 1.0);
      Map<String, Double> sdNullVal = new HashMap<>();
      sdNullVal.put("k", null);
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfStringDoubleMap(sdNullKey));
      assertThrows(CoderException.class, () -> RowWireCodec.sizeOfStringDoubleMap(sdNullVal));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringDoubleMap(sdNullKey, buf, 0, sink));
      assertThrows(
          CoderException.class, () -> RowWireCodec.packStringDoubleMap(sdNullVal, buf, 0, sink));

      assertEquals(1L, RowWireCodec.sizeOfNullMask(-1));
      assertEquals(2L, RowWireCodec.sizeOfNullMask(0));
      assertEquals(18L, RowWireCodec.sizeOfNullMask(130));
    } finally {
      RowWireCodec.scratchPool().release(buf);
    }
  }

  @Test
  public void testPatchWideNullHeaderPrefixAndPutChunkNullMask32() throws Exception {
    byte[] buf = RowWireCodec.scratchPool().acquire();
    try {
      // 1) 512 fields (hdrReserve = VarInt(512) + VarInt(64) = 2 + 1 = 3): no-nulls and 64-byte
      //    null bitmap (exact-fit fast path, no compaction).
      int hdr512 = VarInt.getLength(512) + VarInt.getLength((512 + 7) >>> 3);
      assertEquals(3, hdr512);
      int highest = 0;
      for (int c = 0; c < 16; c++) {
        highest = RowWireCodec.putChunkNullMask32(buf, hdr512, c, 0, highest);
      }
      assertEquals(0, highest);
      int pos = RowWireCodec.patchWideNullHeaderPrefix(buf, 512, highest, hdr512);
      assertEquals(3, pos);
      ByteArrayInputStream in0 = new ByteArrayInputStream(buf, 0, pos);
      assertEquals(512, RowWireCodec.readVarInt(in0));
      assertEquals(0, RowWireCodec.readVarInt(in0));

      highest = 0;
      for (int c = 0; c < 16; c++) {
        int mask = (c == 0) ? 1 : (c == 15 ? (1 << 31) : 0);
        highest = RowWireCodec.putChunkNullMask32(buf, hdr512, c, mask, highest);
      }
      assertEquals(64, highest);
      pos = RowWireCodec.patchWideNullHeaderPrefix(buf, 512, highest, hdr512);
      assertEquals(67, pos);
      ByteArrayInputStream in512 = new ByteArrayInputStream(buf, 0, pos);
      assertEquals(512, RowWireCodec.readVarInt(in512));
      int n512 = RowWireCodec.readVarInt(in512);
      assertEquals(64, n512);
      byte[] decoded512 = RowWireCodec.readNullBytes(in512, n512, new byte[64]);
      assertTrue(RowWireCodec.isNullBitSet(decoded512, n512, 0));
      assertFalse(RowWireCodec.isNullBitSet(decoded512, n512, 1));
      assertFalse(RowWireCodec.isNullBitSet(decoded512, n512, 510));
      assertTrue(RowWireCodec.isNullBitSet(decoded512, n512, 511));

      // 2) 1024 fields (hdrReserve = VarInt(1024) + VarInt(128) = 2 + 2 = 4):
      //    a) nullByteLen == 128 (2-byte VarInt, exact fit at 1017..1024 boundary).
      int hdr1024 = VarInt.getLength(1024) + VarInt.getLength((1024 + 7) >>> 3);
      assertEquals(4, hdr1024);
      highest = 0;
      for (int c = 0; c < 32; c++) {
        int mask = (c == 0) ? 1 : (c == 31 ? (1 << 31) : 0);
        highest = RowWireCodec.putChunkNullMask32(buf, hdr1024, c, mask, highest);
      }
      assertEquals(128, highest);
      pos = RowWireCodec.patchWideNullHeaderPrefix(buf, 1024, highest, hdr1024);
      assertEquals(132, pos);
      ByteArrayInputStream in1024Full = new ByteArrayInputStream(buf, 0, pos);
      assertEquals(1024, RowWireCodec.readVarInt(in1024Full));
      int n1024Full = RowWireCodec.readVarInt(in1024Full);
      assertEquals(128, n1024Full);
      byte[] decoded1024Full = RowWireCodec.readNullBytes(in1024Full, n1024Full, new byte[128]);
      assertTrue(RowWireCodec.isNullBitSet(decoded1024Full, n1024Full, 0));
      assertFalse(RowWireCodec.isNullBitSet(decoded1024Full, n1024Full, 1022));
      assertTrue(RowWireCodec.isNullBitSet(decoded1024Full, n1024Full, 1023));
      assertEquals(1 << 31, RowWireCodec.extractChunkNullMask32(decoded1024Full, n1024Full, 31));

      //    b) Sparse nulls (nullByteLen == 10 < 128): compacts bitmap left from offset 4 to 3.
      highest = 0;
      for (int c = 0; c < 32; c++) {
        int mask = (c == 0) ? (1 << 3) : (c == 2 ? (1 << 15) : 0);
        highest = RowWireCodec.putChunkNullMask32(buf, hdr1024, c, mask, highest);
      }
      assertEquals(10, highest);
      pos = RowWireCodec.patchWideNullHeaderPrefix(buf, 1024, highest, hdr1024);
      assertEquals(13, pos);
      ByteArrayInputStream in1024Sparse = new ByteArrayInputStream(buf, 0, pos);
      assertEquals(1024, RowWireCodec.readVarInt(in1024Sparse));
      int n1024Sparse = RowWireCodec.readVarInt(in1024Sparse);
      assertEquals(10, n1024Sparse);
      byte[] decoded1024Sparse =
          RowWireCodec.readNullBytes(in1024Sparse, n1024Sparse, new byte[16]);
      assertTrue(RowWireCodec.isNullBitSet(decoded1024Sparse, n1024Sparse, 3));
      assertTrue(RowWireCodec.isNullBitSet(decoded1024Sparse, n1024Sparse, 79));
      assertFalse(RowWireCodec.isNullBitSet(decoded1024Sparse, n1024Sparse, 80));

      //    c) Zero nulls with 2-byte reserved header: no copy needed, returns 3.
      pos = RowWireCodec.patchWideNullHeaderPrefix(buf, 1024, 0, hdr1024);
      assertEquals(3, pos);
      ByteArrayInputStream in1024Zero = new ByteArrayInputStream(buf, 0, pos);
      assertEquals(1024, RowWireCodec.readVarInt(in1024Zero));
      assertEquals(0, RowWireCodec.readVarInt(in1024Zero));

      // 3) Invalid arguments fail fast instead of corrupting the wire stream.
      assertThrows(
          IllegalArgumentException.class,
          () -> RowWireCodec.patchWideNullHeaderPrefix(buf, 1024, -1, hdr1024));
      assertThrows(
          IllegalArgumentException.class,
          () -> RowWireCodec.patchWideNullHeaderPrefix(buf, 1024, 128, 3));
    } finally {
      RowWireCodec.scratchPool().release(buf);
    }
  }
}
