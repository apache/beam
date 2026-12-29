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
package org.apache.beam.runners.flink.translation.wrappers.streaming;

import java.io.BufferedInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataInputViewStreamWrapper;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.core.memory.DataOutputViewStreamWrapper;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.runtime.io.disk.iomanager.BlockChannelWriter;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A temporary file that is written once, asynchronously through Flink's {@link IOManager}, and then
 * read by any number of independent readers.
 *
 * <p>Flink's own spilling views support a single reader at a time, but the values of a GroupByKey
 * can be iterated by several iterators at once. This class is not thread-safe.
 */
final class SpillFile implements Closeable {

  private static final int SEGMENT_SIZE = 32 * 1024;
  private static final int NUM_SEGMENTS = 16;

  private final BlockChannelWriter<MemorySegment> writer;
  private final SegmentOutputStream outputStream = new SegmentOutputStream();
  private final DataOutputView output = new DataOutputViewStreamWrapper(outputStream);
  private @Nullable FileChannel readChannel;
  private int activeReaders;
  private boolean closed;

  /** Allocates write buffers, which can be reused once {@link #finishWriting} was called. */
  static List<MemorySegment> allocateSegments() {
    List<MemorySegment> segments = new ArrayList<>(NUM_SEGMENTS);
    for (int i = 0; i < NUM_SEGMENTS; i++) {
      segments.add(MemorySegmentFactory.allocateUnpooledSegment(SEGMENT_SIZE));
    }
    return segments;
  }

  SpillFile(IOManager ioManager, List<MemorySegment> segments) throws IOException {
    writer = ioManager.createBlockChannelWriter(ioManager.createChannel());
    writer.getReturnQueue().addAll(segments);
  }

  DataOutputView output() {
    return output;
  }

  /** Waits until everything is written. Must be called before {@link #newReader}. */
  void finishWriting() throws IOException {
    outputStream.writeLastSegment();
    writer.close();
  }

  /**
   * Returns a view that reads the file from its start. The last segment is written as a whole, so
   * readers have to know how much to read, and call {@link #finishReading} afterwards.
   */
  DataInputView newReader() throws IOException {
    checkNotClosed();
    FileChannel channel = readChannel;
    if (channel == null) {
      channel =
          FileChannel.open(writer.getChannelID().getPathFile().toPath(), StandardOpenOption.READ);
      readChannel = channel;
    }
    activeReaders++;
    return new DataInputViewStreamWrapper(
        new BufferedInputStream(new PositionalInputStream(channel), SEGMENT_SIZE));
  }

  /**
   * Closes the file handle once every reader has finished. Otherwise it would stay open until the
   * file is deleted, and many spilled groups could exhaust the file handles of the process.
   */
  void finishReading() throws IOException {
    activeReaders--;
    if (activeReaders == 0 && readChannel != null) {
      readChannel.close();
      readChannel = null;
    }
  }

  void checkNotClosed() {
    if (closed) {
      throw new IllegalStateException(
          "The values of a GroupByKey were read after the operator that spilled them was closed");
    }
  }

  /** Deletes the file. */
  @Override
  public void close() throws IOException {
    closed = true;
    try (Closeable ignored = writer::closeAndDelete) {
      if (readChannel != null) {
        readChannel.close();
      }
    }
  }

  private final class SegmentOutputStream extends OutputStream {
    private @Nullable MemorySegment segment;
    private int position;

    @Override
    public void write(int b) throws IOException {
      segmentWithSpace().put(position++, (byte) b);
    }

    @Override
    public void write(byte[] bytes, int offset, int length) throws IOException {
      while (length > 0) {
        MemorySegment target = segmentWithSpace();
        int written = Math.min(length, SEGMENT_SIZE - position);
        target.put(position, bytes, offset, written);
        position += written;
        offset += written;
        length -= written;
      }
    }

    private MemorySegment segmentWithSpace() throws IOException {
      MemorySegment current = segment;
      if (current == null || position == SEGMENT_SIZE) {
        writeLastSegment();
        current = writer.getNextReturnedBlock();
        segment = current;
        position = 0;
      }
      return current;
    }

    void writeLastSegment() throws IOException {
      if (segment != null) {
        writer.writeBlock(segment);
        segment = null;
      }
    }
  }

  /** Reads a channel from its own position, so that several streams can share the channel. */
  private static final class PositionalInputStream extends InputStream {
    private final FileChannel channel;
    private long position;

    PositionalInputStream(FileChannel channel) {
      this.channel = channel;
    }

    @Override
    public int read() throws IOException {
      byte[] single = new byte[1];
      return read(single, 0, 1) < 0 ? -1 : single[0] & 0xff;
    }

    @Override
    public int read(byte[] bytes, int offset, int length) throws IOException {
      // The JDK reads through a direct buffer as large as the request, so keep requests small.
      ByteBuffer target = ByteBuffer.wrap(bytes, offset, Math.min(length, SEGMENT_SIZE));
      int read = channel.read(target, position);
      if (read > 0) {
        position += read;
      }
      return read;
    }
  }
}
