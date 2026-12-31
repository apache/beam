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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.Assert.assertArrayEquals;

import java.lang.ref.WeakReference;
import java.nio.channels.FileChannel;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataInputViewStreamWrapper;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.runtime.io.disk.iomanager.IOManager;
import org.apache.flink.runtime.io.disk.iomanager.IOManagerAsync;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests {@link SpillFile}. */
@RunWith(JUnit4.class)
public class SpillFileTest {

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  private static byte[] randomBytes(int size) {
    byte[] bytes = new byte[size];
    new Random(size).nextBytes(bytes);
    return bytes;
  }

  private static SpillFile write(IOManager ioManager, List<MemorySegment> segments, byte[] bytes)
      throws Exception {
    SpillFile file = new SpillFile(ioManager, segments);
    if (bytes.length > 0) {
      // Writes the last byte separately, so that a write can start at the end of a segment.
      file.output().write(bytes, 0, bytes.length - 1);
      file.output().write(bytes[bytes.length - 1]);
    }
    file.finishWriting();
    return file;
  }

  private static byte[] read(DataInputView in, int size) throws Exception {
    byte[] bytes = new byte[size];
    in.readFully(bytes);
    return bytes;
  }

  @Test
  public void filesOfAnySizeCanShareTheirWriteBuffers() throws Exception {
    int[] sizes = {
      0,
      1,
      SpillFile.SEGMENT_SIZE - 1,
      SpillFile.SEGMENT_SIZE,
      SpillFile.SEGMENT_SIZE + 1,
      // Needs every write buffer more than once.
      2 * 1024 * 1024 + 1
    };
    try (IOManager ioManager = new IOManagerAsync(temporaryFolder.getRoot().getPath())) {
      List<MemorySegment> segments = SpillFile.allocateSegments();
      for (int size : sizes) {
        byte[] bytes = randomBytes(size);
        try (SpillFile file = write(ioManager, segments, bytes)) {
          assertArrayEquals("size " + size, bytes, read(file.newReader(), size));
        }
      }
    }
  }

  @Test
  public void readersOfTheSameFileAreIndependent() throws Exception {
    int chunkSize = SpillFile.SEGMENT_SIZE - 1;
    int numChunks = 5;
    byte[] bytes = randomBytes(numChunks * chunkSize);
    try (IOManager ioManager = new IOManagerAsync(temporaryFolder.getRoot().getPath());
        SpillFile file = write(ioManager, SpillFile.allocateSegments(), bytes)) {
      DataInputView first = file.newReader();
      DataInputView second = file.newReader();
      for (int start = 0; start < bytes.length; start += chunkSize) {
        byte[] expected = Arrays.copyOfRange(bytes, start, start + chunkSize);
        assertArrayEquals(expected, read(first, chunkSize));
        assertArrayEquals(expected, read(second, chunkSize));
      }
    }
  }

  @Test
  public void newReaderReusesOpenChannelAfterAbandonedReader() throws Exception {
    byte[] bytes = randomBytes(1024);
    try (IOManager ioManager = new IOManagerAsync(temporaryFolder.getRoot().getPath());
        SpillFile file = write(ioManager, SpillFile.allocateSegments(), bytes)) {
      WeakReference<DataInputViewStreamWrapper> abandoned = new WeakReference<>(file.newReader());
      FileChannel firstChannel = file.readChannel();

      // Wait for GC to enqueue the abandoned reader, then open a second reader.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (abandoned.get() != null && System.nanoTime() < deadline) {
        System.gc();
        Thread.sleep(10);
      }
      // Give the reference handler a moment to enqueue the PhantomReference after clearing the
      // WeakReference.
      FileChannel secondChannel;
      do {
        System.gc();
        Thread.sleep(10);
        try (DataInputViewStreamWrapper second = file.newReader()) {
          secondChannel = file.readChannel();
          assertArrayEquals(bytes, read(second, bytes.length));
        }
      } while (file.readChannel() != null && System.nanoTime() < deadline);

      // Reused the open channel without closing/reopening it, and drained the abandoned reader so
      // closing the second reader closed the channel.
      assertThat(secondChannel, sameInstance(firstChannel));
      assertThat(file.readChannel(), nullValue());
    }
  }
}
