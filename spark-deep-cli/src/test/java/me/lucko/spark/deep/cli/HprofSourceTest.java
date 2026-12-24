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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class HprofSourceTest {

    @Test
    public void testReadsAcrossChunkAndOver2GibBoundary(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("large-sparse.hprof");
        long boundary = 16L * 1024L * 1024L - 2L; // crosses the 16 MiB chunk boundary
        long over2g = 2L * 1024L * 1024L * 1024L + 12345L;
        long size = over2g + 64L;

        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE, StandardOpenOption.SPARSE)) {
            channel.write(ByteBuffer.wrap(new byte[]{0x11, 0x22, 0x33, 0x44}), boundary);
            ByteBuffer eight = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
            eight.putLong(0x1122334455667788L);
            eight.flip();
            channel.write(eight, over2g);
            channel.write(ByteBuffer.wrap(new byte[]{0x7f}), size - 1);
            // sparse logical size without writing the whole file
            channel.truncate(size);
        }

        try (HprofSource source = new HprofSource(file)) {
            assertEquals(size, source.size());
            assertEquals(0x11223344, source.getInt(boundary));
            assertEquals(0x1122334455667788L, source.getLong(over2g));
            assertEquals((byte) 0x7f, source.get(over2g + 63L));
        }
    }
}
