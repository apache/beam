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

import com.google.common.io.Closer;
import java.io.BufferedInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.ref.PhantomReference;
import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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

  static final int SEGMENT_SIZE = 32 * 1024;
  private static final int NUM_SEGMENTS = 16;

  private final BlockChannelWriter<MemorySegment> writer;
  private final SegmentOutputStream outputStream = new SegmentOutputStream();
  private final DataOutputView output = new DataOutputViewStreamWrapper(outputStream);
  private final ReferenceQueue<InputStream> abandonedReaders;
  private final Set<ActiveReader> activeReaders = new HashSet<>();
  private @Nullable FileChannel readChannel;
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
    this(ioManager, segments, new ReferenceQueue<>());
  }

  SpillFile(
      IOManager ioManager,
      List<MemorySegment> segments,
      ReferenceQueue<InputStream> abandonedReaders)
      throws IOException {
    writer = ioManager.createBlockChannelWriter(ioManager.createChannel());
    writer.getReturnQueue().addAll(segments);
    this.abandonedReaders = abandonedReaders;
  }

  DataOutputView output() {
    return output;
  }

  /** Waits until everything is written. Must be called before {@link #newReader}. */
  void finishWriting() throws IOException {
    outputStream.writeLastSegment();
    writer.close();
    writer.getReturnQueue().clear();
  }

  /**
   * Returns a view that reads the file from its start. The last segment is written as a whole, so
   * readers have to know how much to read, and close the view afterwards.
   */
  DataInputViewStreamWrapper newReader() throws IOException {
    checkNotClosed();
    FileChannel channel = readChannel;
    boolean reusedChannel = channel != null;
    if (channel == null) {
      releaseAbandonedReaders(abandonedReaders);
      channel =
          FileChannel.open(writer.getChannelID().getPathFile().toPath(), StandardOpenOption.READ);
      readChannel = channel;
    }
    PositionalInputStream stream = new PositionalInputStream(channel);
    ActiveReader reader = new ActiveReader(stream);
    activeReaders.add(reader);
    stream.activeReader = reader;
    if (reusedChannel) {
      releaseAbandonedReaders(abandonedReaders);
    }
    return new DataInputViewStreamWrapper(new BufferedInputStream(stream, SEGMENT_SIZE));
  }

  @Nullable FileChannel readChannel() {
    return readChannel;
  }

  /**
   * Releases any reader whose stream became unreachable without being closed (for example, an
   * iterator abandoned mid-stream), closing its file's read channel if no other readers remain.
   */
  static void releaseAbandonedReaders(ReferenceQueue<InputStream> queue) throws IOException {
    Reference<?> reference = queue.poll();
    if (reference == null) {
      return;
    }
    Closer closer = Closer.create();
    do {
      ActiveReader reader = (ActiveReader) reference;
      closer.register(reader::release);
    } while ((reference = queue.poll()) != null);
    closer.close();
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
    for (ActiveReader reader : activeReaders) {
      reader.clear();
    }
    activeReaders.clear();
    FileChannel channel = readChannel;
    readChannel = null;
    try (Closeable ignored = writer::closeAndDelete) {
      if (channel != null) {
        channel.close();
      }
    }
  }

  private final class ActiveReader extends PhantomReference<InputStream> {
    ActiveReader(InputStream stream) {
      super(stream, abandonedReaders);
    }

    void release() throws IOException {
      clear();
      if (activeReaders.remove(this) && activeReaders.isEmpty() && readChannel != null) {
        FileChannel channel = readChannel;
        readChannel = null;
        channel.close();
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
    private @Nullable ActiveReader activeReader;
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

    @Override
    public void close() throws IOException {
      if (activeReader != null) {
        activeReader.release();
      }
    }
  }
}
