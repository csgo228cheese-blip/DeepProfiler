/*
 * This file is part of spark.
 *
 *  Copyright (c) lucko (Luck) <luck@lucko.me>
 *  Copyright (c) contributors
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 *  along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package me.lucko.spark.deep.cli;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Chunked, stream-backed reader for HPROF files larger than 2 GiB. The old
 * mapped-buffer reader was limited by {@link ByteBuffer}'s 32-bit capacity and
 * address space; this reader keeps a single bounded 16 MiB window and uses
 * long file positions throughout, so multi-gigabyte dumps parse with normal
 * JVM heap settings instead of failing on mapping.
 */
final class HprofSource implements Closeable {
    private static final int CHUNK_SIZE = 16 * 1024 * 1024;

    private final FileChannel channel;
    private final long size;
    private ByteBuffer chunk;
    private long chunkStart;
    private int chunkLength;
    private boolean closed;

    HprofSource(Path path) throws IOException {
        this.channel = FileChannel.open(path, StandardOpenOption.READ);
        this.size = this.channel.size();
    }

    long size() {
        return this.size;
    }

    private void ensure(long pos) throws IOException {
        if (pos < 0 || pos >= this.size) {
            throw new IndexOutOfBoundsException("HPROF position " + pos + " outside file size " + this.size);
        }
        if (this.chunk == null || pos < this.chunkStart || pos >= this.chunkStart + this.chunkLength) {
            load(pos);
        }
    }

    private void load(long pos) throws IOException {
        long start = (pos / CHUNK_SIZE) * CHUNK_SIZE;
        int len = (int) Math.min(CHUNK_SIZE, this.size - start);
        if (len <= 0) {
            throw new IndexOutOfBoundsException("HPROF position " + pos + " outside file size " + this.size);
        }
        ByteBuffer buffer = ByteBuffer.allocate(len);
        buffer.order(ByteOrder.BIG_ENDIAN);
        long readPos = start;
        while (buffer.hasRemaining()) {
            int read = this.channel.read(buffer, readPos);
            if (read <= 0) {
                break;
            }
            readPos += read;
        }
        buffer.flip();
        this.chunk = buffer;
        this.chunkStart = start;
        this.chunkLength = buffer.limit();
    }

    byte get(long pos) throws IOException {
        ensure(pos);
        return this.chunk.get((int) (pos - this.chunkStart));
    }

    private boolean inChunk(long pos, int length) {
        return this.chunk != null && pos >= this.chunkStart && pos + length <= this.chunkStart + this.chunkLength;
    }

    short getShort(long pos) throws IOException {
        ensure(pos);
        if (inChunk(pos, 2)) {
            return this.chunk.getShort((int) (pos - this.chunkStart));
        }
        return (short) (((get(pos) & 0xff) << 8) | (get(pos + 1) & 0xff));
    }

    int getInt(long pos) throws IOException {
        ensure(pos);
        if (inChunk(pos, 4)) {
            return this.chunk.getInt((int) (pos - this.chunkStart));
        }
        int value = 0;
        for (int i = 0; i < 4; i++) {
            value = (value << 8) | (get(pos + i) & 0xff);
        }
        return value;
    }

    long getLong(long pos) throws IOException {
        ensure(pos);
        if (inChunk(pos, 8)) {
            return this.chunk.getLong((int) (pos - this.chunkStart));
        }
        long value = 0;
        for (int i = 0; i < 8; i++) {
            value = (value << 8) | (get(pos + i) & 0xffL);
        }
        return value;
    }

    @Override
    public void close() throws IOException {
        if (!this.closed) {
            this.closed = true;
            this.chunk = null;
            this.channel.close();
        }
    }
}
