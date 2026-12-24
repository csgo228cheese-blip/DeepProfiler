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

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class HprofAnalyzerTest {

    @Test
    public void testDominatorsAndRetained(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("mini.hprof");
        Files.write(file, buildMiniDump());
        HprofAnalyzer.HeapSummary summary = HprofAnalyzer.analyze(file, Collections.emptyMap(), 10);

        assertEquals(4, summary.reachableCount);
        assertEquals(2, summary.unreachableCount);
        assertEquals(64, summary.reachableShallowBytes);
        assertNotNull(summary.classes.get("Holder"));
        assertEquals(1, summary.classes.get("Holder").count);
        assertEquals(16, summary.classes.get("Holder").shallowBytes);
        assertEquals(3, summary.classes.get("Node").count);
        assertEquals(48, summary.classes.get("Node").shallowBytes);

        assertEquals(4, summary.topRetained.size());
        HprofAnalyzer.ObjectStat top = summary.topRetained.get(0);
        assertEquals(0x2000L, top.objectId);
        assertEquals("Holder", top.className);
        assertEquals(16, top.shallowBytes);
        assertEquals(64, top.retainedBytes);
        assertEquals(2, top.topChildren.size());
        assertEquals(0x2001L, top.topChildren.get(0).objectId);
        assertEquals(32, top.topChildren.get(0).retainedBytes);
        assertTrue(top.dominatorChain.size() >= 1);
    }

    static byte[] buildMiniDump() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(out);
        dos.write("JAVA PROFILE 1.0.2".getBytes(StandardCharsets.ISO_8859_1));
        dos.writeByte(0);
        dos.writeInt(8); // id size
        dos.writeLong(123456789L);

        record(dos, 0x01, utf8(10L, "Holder"));
        record(dos, 0x01, utf8(11L, "Node"));
        record(dos, 0x02, loadClass(1, 0x1000L, 10L));
        record(dos, 0x02, loadClass(2, 0x1001L, 11L));

        ByteArrayOutputStream heap = new ByteArrayOutputStream();
        DataOutputStream h = new DataOutputStream(heap);
        // root unknown -> object 0x2000
        h.writeByte(0xFF);
        h.writeLong(0x2000L);
        // class dumps
        writeClassDump(h, 0x1000L, new byte[]{2, 2});
        writeClassDump(h, 0x1001L, new byte[]{2});
        // instances
        writeInstance(h, 0x2000L, 0x1000L, new long[]{0x2001L, 0x2002L});
        writeInstance(h, 0x2001L, 0x1001L, new long[]{0x2003L});
        writeInstance(h, 0x2002L, 0x1001L, new long[]{0L});
        writeInstance(h, 0x2003L, 0x1001L, new long[]{0L});
        record(dos, 0x1C, heap.toByteArray());
        dos.flush();
        return out.toByteArray();
    }

    private static byte[] utf8(long id, String value) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        DataOutputStream d = new DataOutputStream(b);
        d.writeLong(id);
        d.write(value.getBytes(StandardCharsets.UTF_8));
        return b.toByteArray();
    }

    private static byte[] loadClass(int serial, long classId, long nameId) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        DataOutputStream d = new DataOutputStream(b);
        d.writeInt(serial);
        d.writeLong(classId);
        d.writeInt(0);
        d.writeLong(nameId);
        return b.toByteArray();
    }

    private static void writeClassDump(DataOutputStream d, long classId, byte[] fieldTypes) throws IOException {
        d.writeByte(0x20);
        d.writeLong(classId);
        d.writeInt(0); // stack
        d.writeLong(0); // super
        d.writeLong(0); // loader
        d.writeLong(0); // signers
        d.writeLong(0); // protection domain
        d.writeLong(0);
        d.writeLong(0);
        d.writeInt(16); // instance size
        d.writeShort(0); // constant pool
        d.writeShort(0); // static fields
        d.writeShort(fieldTypes.length);
        for (byte type : fieldTypes) {
            d.writeLong(0); // field name
            d.writeByte(type);
        }
    }

    private static void writeInstance(DataOutputStream d, long id, long classId, long[] refs) throws IOException {
        d.writeByte(0x21);
        d.writeLong(id);
        d.writeInt(0);
        d.writeLong(classId);
        int nbytes = 16;
        d.writeInt(nbytes);
        for (long ref : refs) {
            d.writeLong(ref);
        }
        // pad to nbytes with primitive/dummy bytes
        int written = refs.length * 8;
        for (int i = written; i < nbytes; i++) {
            d.writeByte(0);
        }
    }

    private static void record(DataOutputStream d, int tag, byte[] body) throws IOException {
        d.writeByte(tag);
        d.writeInt(0);
        d.writeInt(body.length);
        d.write(body);
    }
}
