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
package org.apache.beam.sdk.io.iceberg.maintenance;

import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * A {@link FileIO} over {@link HadoopFileIO}, which tests name with {@code io-impl}. It records the
 * files it opens, creates and deletes. It can also fail when it's initialized, or when it opens,
 * writes or closes a file. The records and faults are static, since the unit builds its own
 * instance from the table spec, where the test can't reach it.
 */
public class TestFileIO implements FileIO {
  static final List<String> OPENED = Collections.synchronizedList(new ArrayList<>());
  static final List<String> CREATED = Collections.synchronizedList(new ArrayList<>());
  static final List<String> DELETED = Collections.synchronizedList(new ArrayList<>());

  /** Initializing an instance fails. */
  static volatile boolean failInitialize;

  /** Opening a file whose path contains this fails. */
  static volatile @Nullable String failOpen;

  /** Every write to a file this creates fails. */
  static volatile boolean failWrite;

  /** Closing a file this creates fails after its bytes are written, as a failed upload does. */
  static volatile boolean failClose;

  private final HadoopFileIO delegate = new HadoopFileIO(new Configuration());
  private Map<String, String> properties = ImmutableMap.of();

  public TestFileIO() {}

  static void reset() {
    OPENED.clear();
    CREATED.clear();
    DELETED.clear();
    failInitialize = false;
    failOpen = null;
    failWrite = false;
    failClose = false;
  }

  @Override
  public void initialize(Map<String, String> properties) {
    if (failInitialize) {
      throw new IllegalStateException("Failed to initialize the test FileIO");
    }
    this.properties = ImmutableMap.copyOf(properties);
    delegate.initialize(properties);
  }

  @Override
  public Map<String, String> properties() {
    return properties;
  }

  @Override
  public InputFile newInputFile(String path) {
    return delegate.newInputFile(open(path));
  }

  @Override
  public InputFile newInputFile(String path, long length) {
    return delegate.newInputFile(open(path), length);
  }

  private static String open(String path) {
    OPENED.add(path);
    String fail = failOpen;
    if (fail != null && path.contains(fail)) {
      throw new UncheckedIOException(new IOException("Failed to open " + path));
    }
    return path;
  }

  @Override
  public OutputFile newOutputFile(String path) {
    OutputFile file = delegate.newOutputFile(path);
    return new OutputFile() {
      @Override
      public PositionOutputStream create() {
        return created(path, file.create());
      }

      @Override
      public PositionOutputStream createOrOverwrite() {
        return created(path, file.createOrOverwrite());
      }

      @Override
      public String location() {
        return file.location();
      }

      @Override
      public InputFile toInputFile() {
        return file.toInputFile();
      }
    };
  }

  private static PositionOutputStream created(String path, PositionOutputStream stream) {
    CREATED.add(path);
    return new PositionOutputStream() {
      private boolean closed = false;

      @Override
      public long getPos() throws IOException {
        return stream.getPos();
      }

      @Override
      public void write(int b) throws IOException {
        checkWrite();
        stream.write(b);
      }

      @Override
      public void write(byte[] b, int off, int len) throws IOException {
        checkWrite();
        stream.write(b, off, len);
      }

      private void checkWrite() throws IOException {
        if (failWrite) {
          throw new IOException("Failed to write " + path);
        }
      }

      @Override
      public void flush() throws IOException {
        stream.flush();
      }

      @Override
      public void close() throws IOException {
        if (closed) {
          return;
        }
        closed = true;
        stream.close();
        if (failClose) {
          throw new IOException("Failed to upload " + path);
        }
      }
    };
  }

  @Override
  public void deleteFile(String path) {
    DELETED.add(path);
    delegate.deleteFile(path);
  }

  @Override
  public void close() {
    delegate.close();
  }
}
