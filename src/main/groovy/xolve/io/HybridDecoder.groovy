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
import org.apache.parquet.column.values.bitpacking.BytePacker
import org.apache.parquet.column.values.bitpacking.Packer

import java.nio.ByteBuffer

/**
 * Parquet's RLE/bit-packed hybrid encoding (definition levels and dictionary ids), decoded a run at
 * a time into int arrays: an RLE run becomes one {@code Arrays.fill}, a bit-packed run is unpacked
 * eight values at a time by parquet-encoding's generated packers. No per-value virtual calls.
 */
@CompileStatic
final class HybridDecoder {
    private final ByteBuffer buf
    private int pos
    private final int end
    private final int bitWidth
    private final int byteWidth
    private final BytePacker packer

    private boolean rle
    private int left
    private int rleValue
    private int[] packed = new int[512]
    private int packedPos

    HybridDecoder(ByteBuffer buf, int pos, int end, int bitWidth) {
        this.buf = buf
        this.pos = pos
        this.end = end
        this.bitWidth = bitWidth
        this.byteWidth = (bitWidth + 7) >> 3
        this.packer = Packer.LITTLE_ENDIAN.newBytePacker(bitWidth)
    }

    /** reads n values into dst[off..off+n) */
    void read(int[] dst, int off, int n) {
        while (n > 0) {
            if (left == 0) nextRun()
            int take = Math.min(n, left)
            if (rle) Arrays.fill(dst, off, off + take, rleValue)
            else { System.arraycopy(packed, packedPos, dst, off, take); packedPos += take }
            left -= take
            off += take
            n -= take
        }
    }

    /** skips n values */
    void skip(int n) {
        while (n > 0) {
            if (left == 0) nextRun()
            int take = Math.min(n, left)
            if (!rle) packedPos += take
            left -= take
            n -= take
        }
    }

    private void nextRun() {
        if (pos >= end) throw new IllegalStateException('RLE/bit-packed data exhausted')
        int header = readVarInt()
        if ((header & 1) == 0) {
            rle = true
            left = header >>> 1
            int v = 0
            for (int i = 0; i < byteWidth; i++) v |= (buf.get(pos++) & 0xFF) << (8 * i)
            rleValue = v
        } else {
            rle = false
            int groups = header >>> 1
            int count = groups * 8
            if (packed.length < count) packed = new int[count]
            // the last run of a page may be cut short: unpack only the groups that are present
            int available = Math.min(groups, (end - pos).intdiv(Math.max(bitWidth, 1)) as int)
            if (bitWidth == 0) Arrays.fill(packed, 0, count, 0)
            else for (int g = 0; g < available; g++) packer.unpack8Values(buf, pos + g * bitWidth, packed, g * 8)
            pos += groups * bitWidth
            packedPos = 0
            left = count
        }
    }

    private int readVarInt() {
        int value = 0, shift = 0, b
        do {
            b = buf.get(pos++) & 0xFF
            value |= (b & 0x7F) << shift
            shift += 7
        } while ((b & 0x80) != 0)
        value
    }
}
