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
import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertArrayEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.apache.flink.core.memory.DataInputView;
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
    file.output().write(bytes);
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
    try (IOManager ioManager = new IOManagerAsync(temporaryFolder.getRoot().getPath())) {
      List<MemorySegment> segments = SpillFile.allocateSegments();
      List<MemorySegment> allocated = new ArrayList<>(segments);
      byte[] small = randomBytes(10);
      byte[] large = randomBytes(2 * 1024 * 1024 + 1);

      try (SpillFile smallFile = write(ioManager, segments, small);
          SpillFile largeFile = write(ioManager, segments, large)) {
        // No buffer is lost, even though the small file only needed one.
        assertThat(segments, is(allocated));
        assertArrayEquals(large, read(largeFile.newReader(), large.length));
        assertArrayEquals(small, read(smallFile.newReader(), small.length));
      }
    }
  }
}
