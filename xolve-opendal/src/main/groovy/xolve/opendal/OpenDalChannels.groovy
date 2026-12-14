/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package xolve.opendal

import groovy.transform.CompileStatic
import org.apache.opendal.OperatorOutputStream

import java.nio.ByteBuffer
import java.nio.channels.NonWritableChannelException
import java.nio.channels.SeekableByteChannel

/** Channels over OpenDAL: positioned reads become ranged reads, writes stream to one object. */
@CompileStatic
class OpenDalChannels {
    /**
     * Bytes a small read fetches at least (a footer's length, page headers): they share a request.
     * Big reads (Parquet reads a column chunk, or adjacent chunks, in one) fetch exactly what they
     * ask for, so a query reads only its columns. Near the end of a file, the read takes the file's
     * last readAhead bytes: Parquet reads the footer's length from the last 8 bytes and then the
     * footer before it, one request instead of two.
     */
    static int readAhead = Integer.getInteger('xolve.opendal.readAhead', 64 * 1024)

    @CompileStatic
    static class Read implements SeekableByteChannel {
        private final OpenDalPath path
        private final long size
        private long position
        private byte[] buffer = new byte[0]
        private long bufferStart = 0
        private boolean open = true

        Read(OpenDalPath path, long size) {
            this.path = path
            this.size = size
        }

        int read(ByteBuffer dst) {
            if (position >= size) return -1
            if (position < bufferStart || position >= bufferStart + buffer.length) {
                if (position + readAhead >= size && dst.remaining() < readAhead) {
                    // the tail: the footer and its length together, cached per file
                    bufferStart = Math.max(0L, size - readAhead)
                    buffer = path.fs.tail(path.key(), bufferStart, size)
                } else {
                    long n = Math.min(size - position, Math.max((long) dst.remaining(), (long) readAhead))
                    buffer = path.fs.operator.read(path.key(), position, n)
                    bufferStart = position
                    path.fs.reads.incrementAndGet()
                    path.fs.bytesRead.addAndGet(buffer.length)
                }
                if (buffer.length == 0) return -1
            }
            int offset = (int) (position - bufferStart)
            int n = Math.min(dst.remaining(), buffer.length - offset)
            dst.put(buffer, offset, n)
            position += n
            n
        }

        int write(ByteBuffer src) { throw new NonWritableChannelException() }

        long position() { position }

        SeekableByteChannel position(long p) { position = p; this }

        long size() { size }

        SeekableByteChannel truncate(long s) { throw new NonWritableChannelException() }

        boolean isOpen() { open }

        void close() { open = false; buffer = new byte[0] }
    }

    @CompileStatic
    static class Write implements SeekableByteChannel {
        private final OperatorOutputStream out
        private long position
        private boolean open = true

        Write(OpenDalPath path) { this.out = path.fs.operator.createOutputStream(path.key()) }

        int read(ByteBuffer dst) { throw new UnsupportedOperationException('a write channel') }

        int write(ByteBuffer src) {
            int n = src.remaining()
            byte[] b = new byte[n]
            src.get(b)
            out.write(b, 0, n)
            position += n
            n
        }

        long position() { position }

        SeekableByteChannel position(long p) {
            if (p != position) throw new UnsupportedOperationException('objects are written in order')
            this
        }

        long size() { position }

        SeekableByteChannel truncate(long s) { throw new UnsupportedOperationException() }

        boolean isOpen() { open }

        void close() {
            if (!open) return
            open = false
            out.close()
        }
    }
}
