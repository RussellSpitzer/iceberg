/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark.validation;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;

/** An in-memory FileIO that counts the streams that readers did not close. */
public class TrackingFileIO extends InMemoryFileIO {
  private static final AtomicInteger OPENED = new AtomicInteger();
  private static final AtomicInteger CLOSED = new AtomicInteger();

  /** Describes the streams since the last call. */
  static String takeStreams() {
    int opened = OPENED.getAndSet(0);
    int closed = CLOSED.getAndSet(0);
    return opened > 0 ? (opened - closed) + " streams left open" : "no streams opened";
  }

  @Override
  public InputFile newInputFile(String location) {
    return new TrackedInputFile(super.newInputFile(location));
  }

  @Override
  public InputFile newInputFile(String location, long length) {
    return newInputFile(location);
  }

  private static class TrackedInputFile implements InputFile {
    private final InputFile file;

    private TrackedInputFile(InputFile file) {
      this.file = file;
    }

    @Override
    public long getLength() {
      return file.getLength();
    }

    @Override
    public SeekableInputStream newStream() {
      OPENED.incrementAndGet();
      return new TrackedStream(file.newStream());
    }

    @Override
    public String location() {
      return file.location();
    }

    @Override
    public boolean exists() {
      return file.exists();
    }
  }

  private static class TrackedStream extends SeekableInputStream {
    private final SeekableInputStream stream;
    private boolean closed = false;

    private TrackedStream(SeekableInputStream stream) {
      this.stream = stream;
    }

    @Override
    public long getPos() throws IOException {
      return stream.getPos();
    }

    @Override
    public void seek(long newPos) throws IOException {
      stream.seek(newPos);
    }

    @Override
    public int read() throws IOException {
      return stream.read();
    }

    @Override
    public int read(byte[] bytes, int offset, int length) throws IOException {
      return stream.read(bytes, offset, length);
    }

    @Override
    public void close() throws IOException {
      if (!closed) {
        closed = true;
        CLOSED.incrementAndGet();
      }

      stream.close();
    }
  }
}
