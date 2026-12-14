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
package xolve.io

import groovy.transform.CompileStatic
import org.apache.parquet.io.InputFile
import org.apache.parquet.io.LocalInputFile
import org.apache.parquet.io.SeekableInputStream

import java.nio.ByteBuffer
import java.nio.channels.SeekableByteChannel
import java.nio.file.Files
import java.nio.file.Path

/** Parquet InputFiles for any java.nio.file.Path (see XolvePaths). */
@CompileStatic
class PathInputFiles {
    /** a Parquet InputFile for a path: Parquet's own for local files, a ranged-read channel otherwise */
    static InputFile inputFile(Path p) {
        XolvePaths.isLocal(p) ? new LocalInputFile(p) : new ChannelInputFile(p)
    }

    /** an InputFile over Files.newByteChannel: each positioned read is a ranged read */
    @CompileStatic
    static class ChannelInputFile implements InputFile {
        final Path path
        private long length = -1

        ChannelInputFile(Path path) { this.path = path }

        long getLength() {
            if (length < 0) length = Files.size(path)
            length
        }

        SeekableInputStream newStream() { new ChannelStream(Files.newByteChannel(path)) }

        String toString() { path.toUri().toString() }
    }

    @CompileStatic
    static class ChannelStream extends SeekableInputStream {
        private final SeekableByteChannel channel

        ChannelStream(SeekableByteChannel channel) { this.channel = channel }

        long getPos() { channel.position() }

        void seek(long pos) { channel.position(pos) }

        int read() {
            def one = ByteBuffer.allocate(1)
            channel.read(one) == 1 ? (one.get(0) & 0xff) : -1
        }

        int read(byte[] b, int off, int len) {
            if (len == 0) return 0
            channel.read(ByteBuffer.wrap(b, off, len))
        }

        void readFully(byte[] bytes) { readFully(bytes, 0, bytes.length) }

        void readFully(byte[] bytes, int start, int len) { readFully(ByteBuffer.wrap(bytes, start, len)) }

        int read(ByteBuffer buf) { channel.read(buf) }

        void readFully(ByteBuffer buf) {
            while (buf.hasRemaining()) {
                if (channel.read(buf) < 0) throw new EOFException("Reached the end of the file with ${buf.remaining()} bytes left to read")
            }
        }

        void close() { channel.close() }
    }
}
