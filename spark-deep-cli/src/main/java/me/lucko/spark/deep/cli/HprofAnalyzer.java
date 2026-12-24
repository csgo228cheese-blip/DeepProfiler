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

import me.lucko.spark.common.sampler.deep.DeepAnalysis;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.PriorityQueue;

/**
 * Streaming HPROF 1.0.2 parser, dominator (Lengauer-Tarjan) retained-size
 * computation and compact heap summary builder. The graph is released before
 * returning the summary, so two dumps can be compared sequentially.
 */
final class HprofAnalyzer {

    private static final int TAG_UTF8 = 0x01;
    private static final int TAG_LOAD_CLASS = 0x02;
    private static final int TAG_HEAP_DUMP = 0x0C;
    private static final int TAG_HEAP_DUMP_SEGMENT = 0x1C;
    private static final int TAG_HEAP_DUMP_END = 0x2C;

    private static final int SUB_ROOT_UNKNOWN = 0xFF;
    private static final int SUB_ROOT_JNI_GLOBAL = 0x01;
    private static final int SUB_ROOT_JNI_LOCAL = 0x02;
    private static final int SUB_ROOT_JAVA_FRAME = 0x03;
    private static final int SUB_ROOT_NATIVE_STACK = 0x04;
    private static final int SUB_ROOT_STICKY_CLASS = 0x05;
    private static final int SUB_ROOT_THREAD_BLOCK = 0x06;
    private static final int SUB_ROOT_MONITOR_USED = 0x07;
    private static final int SUB_ROOT_THREAD_OBJ = 0x08;
    private static final int SUB_ROOT_INTERNED_STRING = 0x89;
    private static final int SUB_ROOT_FINALIZING = 0x8A;
    private static final int SUB_ROOT_DEBUGGER = 0x8B;
    private static final int SUB_ROOT_REFERENCE_CLEANUP = 0x8C;
    private static final int SUB_ROOT_VM_INTERNAL = 0x8D;
    private static final int SUB_ROOT_JNI_MONITOR = 0x8E;
    private static final int SUB_CLASS_DUMP = 0x20;
    private static final int SUB_INSTANCE_DUMP = 0x21;
    private static final int SUB_OBJ_ARRAY_DUMP = 0x22;
    private static final int SUB_PRIM_ARRAY_DUMP = 0x23;
    private static final int SUB_HEAP_DUMP_INFO = 0xFE;

    private static final int[] PRIM_SIZE = new int[16];
    static {
        PRIM_SIZE[4] = 1;  // boolean
        PRIM_SIZE[5] = 2;  // char
        PRIM_SIZE[6] = 4;  // float
        PRIM_SIZE[7] = 8;  // double
        PRIM_SIZE[8] = 1;  // byte
        PRIM_SIZE[9] = 2;  // short
        PRIM_SIZE[10] = 4; // int
        PRIM_SIZE[11] = 8; // long
    }
    private static final String[] PRIM_ARRAY_NAME = new String[16];
    static {
        PRIM_ARRAY_NAME[4] = "boolean[]";
        PRIM_ARRAY_NAME[5] = "char[]";
        PRIM_ARRAY_NAME[6] = "float[]";
        PRIM_ARRAY_NAME[7] = "double[]";
        PRIM_ARRAY_NAME[8] = "byte[]";
        PRIM_ARRAY_NAME[9] = "short[]";
        PRIM_ARRAY_NAME[10] = "int[]";
        PRIM_ARRAY_NAME[11] = "long[]";
    }

    private HprofAnalyzer() {
    }

    static HeapSummary analyze(Path file, Map<String, String> classSources, int topObjects) {
        try {
            return new Run(file, classSources, topObjects).run();
        } catch (IOException e) {
            throw new CliException("failed to parse HPROF " + file + ": " + e.getMessage());
        }
    }

    // ---------------------------------------------------------------------
    // Summary model
    // ---------------------------------------------------------------------

    static final class HeapSummary {
        String file;
        int idSize;
        long timestampMs;
        long generatedAtMs = System.currentTimeMillis();
        int nodeCount;
        int reachableCount;
        int unreachableCount;
        long reachableShallowBytes;
        long totalObjects;
        final Map<String, ClassStat> classes = new LinkedHashMap<>();
        final Map<String, SourceStat> sources = new LinkedHashMap<>();
        final Map<String, LoaderStat> loaders = new LinkedHashMap<>();
        final List<ObjectStat> topRetained = new ArrayList<>();
        final List<ArrayStat> biggestArrays = new ArrayList<>();
        final List<StaticCacheStat> staticCaches = new ArrayList<>();
    }

    static final class ClassStat {
        String className;
        String source;
        long count;
        long shallowBytes;
        long retainedBytes;
    }

    static final class SourceStat {
        String source;
        long count;
        long shallowBytes;
        long retainedBytes;
    }

    static final class LoaderStat {
        String loaderId;
        String loaderClass;
        long count;
        long shallowBytes;
    }

    static final class ObjectStat {
        long objectId;
        String className;
        String source;
        long shallowBytes;
        long retainedBytes;
        List<ChainEntry> dominatorChain = new ArrayList<>();
        List<ObjectStat> topChildren = new ArrayList<>();
    }

    static final class ChainEntry {
        long objectId;
        String className;
        long shallowBytes;
        long retainedBytes;
    }

    static final class ArrayStat {
        long objectId;
        String className;
        String source;
        long elements;
        long shallowBytes;
    }

    static final class StaticCacheStat {
        long objectId;
        String className;
        String source;
        long retainedBytes;
        int staticRefs;
    }

    // ---------------------------------------------------------------------
    // Parse/analyse run
    // ---------------------------------------------------------------------

    private static final class ClassInfo {
        long classId;
        long superId;
        long loaderId;
        int instanceSize;
        byte[] fieldTypes;
        long[] staticRefs;
    }

    private static final class Run {
        final Path file;
        final Map<String, String> classSources;
        final int topObjects;

        MappedByteBuffer buf;
        int idSize;
        long timestampMs;

        final Map<Long, String> strings = new HashMap<>();
        final Map<Long, Long> loadClassNameIds = new LinkedHashMap<>();
        final Map<Long, ClassInfo> classInfos = new HashMap<>();
        final List<String> classNames = new ArrayList<>();
        final Map<Long, Integer> classIdToKey = new HashMap<>();
        final List<Long> classLoaderIds = new ArrayList<>();
        final Map<Long, String> classObjIdToName = new HashMap<>();
        final Map<Long, int[]> refOffsetCache = new HashMap<>();

        int primKeyStart;
        int classObjectKey;
        int unknownClassKey;
        int unknownArrayClassKey;

        LongList ids = new LongList();
        IntList classKeys = new IntList();
        LongList sizes = new LongList();
        ByteList kinds = new ByteList();
        LongList rawRefs = new LongList();
        IntList refCounts = new IntList();
        LongList rootIds = new LongList();
        ByteList rootTypes = new ByteList();

        Run(Path file, Map<String, String> classSources, int topObjects) throws IOException {
            this.file = file;
            this.classSources = classSources == null ? Collections.emptyMap() : classSources;
            this.topObjects = Math.max(1, topObjects);
            try (FileChannel ch = FileChannel.open(file, StandardOpenOption.READ)) {
                long size = ch.size();
                if (size > Integer.MAX_VALUE) {
                    throw new IOException("HPROF files larger than 2 GiB are not supported by this mapped reader");
                }
                this.buf = ch.map(FileChannel.MapMode.READ_ONLY, 0, size);
                this.buf.order(ByteOrder.BIG_ENDIAN);
            }
        }

        HeapSummary run() throws IOException {
            parseHeader();
            pass1();
            prepareClasses();
            pass2();
            return analyseGraph();
        }

        void parseHeader() throws IOException {
            if (this.buf.limit() < 32) {
                throw new IOException("file too short");
            }
            byte[] head = new byte[16];
            for (int i = 0; i < head.length; i++) head[i] = this.buf.get(i);
            String magic = new String(head, StandardCharsets.ISO_8859_1);
            if (!magic.startsWith("JAVA PROFILE")) {
                throw new IOException("not an HPROF file");
            }
            int zero = -1;
            for (int i = 0; i < Math.min(64, this.buf.limit()); i++) {
                if (this.buf.get(i) == 0) {
                    zero = i;
                    break;
                }
            }
            if (zero < 0) throw new IOException("malformed HPROF header");
            this.idSize = this.buf.getInt(zero + 1);
            this.timestampMs = this.buf.getLong(zero + 5);
            if (this.idSize != 4 && this.idSize != 8) throw new IOException("unsupported id size " + this.idSize);
        }

        long recordStart() {
            int zero = -1;
            for (int i = 0; i < 64; i++) {
                if (this.buf.get(i) == 0) { zero = i; break; }
            }
            return zero + 1 + 4 + 8;
        }

        long getId(long pos) {
            if (this.idSize == 8) {
                return this.buf.getLong((int) pos);
            }
            return this.buf.getInt((int) pos) & 0xffffffffL;
        }

        void pass1() throws IOException {
            long limit = this.buf.limit();
            long pos = recordStart();
            while (pos + 9 <= limit) {
                int tag = this.buf.get((int) pos) & 0xff;
                long len = this.buf.getInt((int) pos + 5) & 0xffffffffL;
                long body = pos + 9;
                long end = body + len;
                if (end > limit) {
                    break;
                }
                if (tag == TAG_UTF8) {
                    long sid = getId(body);
                    byte[] bytes = new byte[(int) (end - body - this.idSize)];
                    for (int i = 0; i < bytes.length; i++) {
                        bytes[i] = this.buf.get((int) (body + this.idSize + i));
                    }
                    this.strings.put(sid, new String(bytes, StandardCharsets.UTF_8));
                } else if (tag == TAG_LOAD_CLASS) {
                    long classObjId = getId(body + 4);
                    long nameId = getId(body + 4 + this.idSize + 4);
                    this.loadClassNameIds.put(classObjId, nameId);
                } else if (tag == TAG_HEAP_DUMP || tag == TAG_HEAP_DUMP_SEGMENT) {
                    long p = body;
                    while (p < end) {
                        int st = this.buf.get((int) p) & 0xff;
                        long next;
                        if (st == SUB_CLASS_DUMP) {
                            next = parseClassDump(p + 1);
                        } else {
                            next = skipSub(p + 1, st);
                        }
                        if (next <= p || next > end) {
                            throw new IOException("corrupt heap segment at " + p + " (subtag 0x" + Integer.toHexString(st) + ")");
                        }
                        p = next;
                    }
                }
                pos = end;
            }
        }

        long parseClassDump(long p) throws IOException {
            long cid = getId(p); p += this.idSize;
            p += 4; // stack serial
            long superId = getId(p); p += this.idSize;
            long loaderId = getId(p); p += this.idSize;
            p += 4L * this.idSize; // signers, protection domain, reserved x2
            int instanceSize = this.buf.getInt((int) p); p += 4;
            int cpCount = this.buf.getShort((int) p) & 0xffff; p += 2;
            for (int i = 0; i < cpCount; i++) {
                p += 2;
                int type = this.buf.get((int) p) & 0xff; p += 1;
                p += valueSize(type);
            }
            int staticCount = this.buf.getShort((int) p) & 0xffff; p += 2;
            LongList staticRefs = new LongList();
            for (int i = 0; i < staticCount; i++) {
                p += this.idSize; // name id
                int type = this.buf.get((int) p) & 0xff; p += 1;
                int size = valueSize(type);
                if (type == 2) {
                    long ref = getId(p);
                    if (ref != 0) staticRefs.add(ref);
                }
                p += size;
            }
            int fieldCount = this.buf.getShort((int) p) & 0xffff; p += 2;
            byte[] fieldTypes = new byte[fieldCount];
            for (int i = 0; i < fieldCount; i++) {
                p += this.idSize;
                fieldTypes[i] = this.buf.get((int) p); p += 1;
            }
            ClassInfo info = new ClassInfo();
            info.classId = cid;
            info.superId = superId;
            info.loaderId = loaderId;
            info.instanceSize = instanceSize;
            info.fieldTypes = fieldTypes;
            info.staticRefs = staticRefs.toArray();
            this.classInfos.put(cid, info);
            return p;
        }

        int valueSize(int type) throws IOException {
            if (type == 2) return this.idSize;
            if (type < 0 || type >= PRIM_SIZE.length || PRIM_SIZE[type] == 0) {
                throw new IOException("unknown HPROF basic type " + type);
            }
            return PRIM_SIZE[type];
        }

        long skipSub(long p, int st) throws IOException {
            switch (st) {
                case SUB_ROOT_UNKNOWN:
                case SUB_ROOT_STICKY_CLASS:
                case SUB_ROOT_MONITOR_USED:
                case SUB_ROOT_INTERNED_STRING:
                case SUB_ROOT_FINALIZING:
                case SUB_ROOT_DEBUGGER:
                case SUB_ROOT_REFERENCE_CLEANUP:
                case SUB_ROOT_VM_INTERNAL:
                    return p + this.idSize;
                case SUB_ROOT_JNI_GLOBAL:
                    return p + 2L * this.idSize;
                case SUB_ROOT_JNI_LOCAL:
                case SUB_ROOT_JAVA_FRAME:
                case SUB_ROOT_THREAD_OBJ:
                case SUB_ROOT_JNI_MONITOR:
                    return p + this.idSize + 8;
                case SUB_ROOT_NATIVE_STACK:
                case SUB_ROOT_THREAD_BLOCK:
                    return p + this.idSize + 4;
                case SUB_HEAP_DUMP_INFO:
                    return p + this.idSize + 4;
                case SUB_CLASS_DUMP: {
                    long q = p;
                    q += this.idSize; // cid
                    q += 4;
                    q += 6L * this.idSize;
                    q += 4;
                    int cp = this.buf.getShort((int) q) & 0xffff; q += 2;
                    for (int i = 0; i < cp; i++) {
                        q += 2;
                        int t = this.buf.get((int) q) & 0xff; q += 1;
                        q += valueSize(t);
                    }
                    int sf = this.buf.getShort((int) q) & 0xffff; q += 2;
                    for (int i = 0; i < sf; i++) {
                        q += this.idSize;
                        int t = this.buf.get((int) q) & 0xff; q += 1;
                        q += valueSize(t);
                    }
                    int nf = this.buf.getShort((int) q) & 0xffff; q += 2;
                    q += (long) nf * (this.idSize + 1);
                    return q;
                }
                case SUB_INSTANCE_DUMP: {
                    long q = p + this.idSize + 4 + this.idSize;
                    int nbytes = this.buf.getInt((int) q);
                    return q + 4 + (nbytes & 0xffffffffL);
                }
                case SUB_OBJ_ARRAY_DUMP: {
                    long q = p + this.idSize + 4;
                    int n = this.buf.getInt((int) q); q += 4;
                    q += this.idSize;
                    return q + (long) n * this.idSize;
                }
                case SUB_PRIM_ARRAY_DUMP: {
                    long q = p + this.idSize + 4;
                    int n = this.buf.getInt((int) q); q += 4;
                    int et = this.buf.get((int) q) & 0xff; q += 1;
                    if (et < 0 || et >= PRIM_SIZE.length || PRIM_SIZE[et] == 0) {
                        throw new IOException("unknown primitive array type " + et);
                    }
                    return q + (long) n * PRIM_SIZE[et];
                }
                default:
                    throw new IOException("unknown heap subrecord 0x" + Integer.toHexString(st) + " at " + (p - 1));
            }
        }

        void prepareClasses() {
            for (Map.Entry<Long, Long> e : this.loadClassNameIds.entrySet()) {
                String raw = this.strings.get(e.getValue());
                String name = raw == null ? "" : raw.replace('/', '.');
                this.classObjIdToName.put(e.getKey(), name);
                this.classIdToKey.put(e.getKey(), this.classNames.size());
                this.classNames.add(name);
                ClassInfo info = this.classInfos.get(e.getKey());
                this.classLoaderIds.add(info == null ? 0L : info.loaderId);
            }
            this.primKeyStart = this.classNames.size();
            for (int t : new int[]{4, 5, 6, 7, 8, 9, 10, 11}) {
                this.classNames.add(PRIM_ARRAY_NAME[t]);
                this.classLoaderIds.add(0L);
            }
            this.classObjectKey = this.classNames.size();
            this.classNames.add("<class object>");
            this.classLoaderIds.add(0L);
            this.unknownClassKey = this.classNames.size();
            this.classNames.add("<unknown>");
            this.classLoaderIds.add(0L);
            this.unknownArrayClassKey = this.classNames.size();
            this.classNames.add("<unknown array>");
            this.classLoaderIds.add(0L);
        }

        int classKeyFor(long cid) {
            Integer key = this.classIdToKey.get(cid);
            if (key != null) return key;
            return this.unknownClassKey;
        }

        int[] refOffsets(long cid) throws IOException {
            int[] cached = this.refOffsetCache.get(cid);
            if (cached != null) return cached;
            List<Integer> offsets = new ArrayList<>();
            int pos = 0;
            long cur = cid;
            int guard = 0;
            while (cur != 0 && guard++ < 128) {
                ClassInfo info = this.classInfos.get(cur);
                if (info == null) break;
                for (byte t : info.fieldTypes) {
                    if (t == 2) {
                        offsets.add(pos);
                        pos += this.idSize;
                    } else {
                        pos += valueSize(t & 0xff);
                    }
                }
                cur = info.superId;
            }
            int[] result = new int[offsets.size()];
            for (int i = 0; i < result.length; i++) result[i] = offsets.get(i);
            this.refOffsetCache.put(cid, result);
            return result;
        }

        void pass2() throws IOException {
            long limit = this.buf.limit();
            long pos = recordStart();
            while (pos + 9 <= limit) {
                int tag = this.buf.get((int) pos) & 0xff;
                long len = this.buf.getInt((int) pos + 5) & 0xffffffffL;
                long body = pos + 9;
                long end = body + len;
                if (end > limit) break;
                if (tag == TAG_HEAP_DUMP || tag == TAG_HEAP_DUMP_SEGMENT) {
                    long p = body;
                    while (p < end) {
                        int st = this.buf.get((int) p) & 0xff;
                        long next;
                        if (st == SUB_INSTANCE_DUMP) {
                            next = readInstance(p + 1);
                        } else if (st == SUB_OBJ_ARRAY_DUMP) {
                            next = readObjArray(p + 1);
                        } else if (st == SUB_PRIM_ARRAY_DUMP) {
                            next = readPrimArray(p + 1);
                        } else if (st == SUB_CLASS_DUMP) {
                            next = skipSub(p + 1, st);
                        } else if (isRoot(st)) {
                            long id = getId(p + 1);
                            this.rootIds.add(id);
                            this.rootTypes.add((byte) st);
                            next = skipSub(p + 1, st);
                        } else if (st == SUB_HEAP_DUMP_INFO) {
                            next = skipSub(p + 1, st);
                        } else {
                            throw new IOException("unknown heap subrecord 0x" + Integer.toHexString(st) + " at " + p);
                        }
                        if (next <= p || next > end) {
                            throw new IOException("corrupt heap segment at " + p + " (subtag 0x" + Integer.toHexString(st) + ")");
                        }
                        p = next;
                    }
                }
                pos = end;
            }

            // append class objects as nodes so statics/superclasses keep classes reachable
            for (Map.Entry<Long, Integer> e : this.classIdToKey.entrySet()) {
                long cid = e.getKey();
                int key = e.getValue();
                this.ids.add(cid);
                this.classKeys.add(this.classObjectKey);
                this.sizes.add(0);
                this.kinds.add((byte) 3);
                int count = 0;
                ClassInfo info = this.classInfos.get(cid);
                if (info != null) {
                    for (long ref : info.staticRefs) {
                        if (ref != 0) {
                            this.rawRefs.add(ref);
                            count++;
                        }
                    }
                    if (info.superId != 0) {
                        this.rawRefs.add(info.superId);
                        count++;
                    }
                }
                this.refCounts.add(count);
                // keep the class key mapping referenced (javac lints); class object key is synthetic
                if (key < 0) throw new IllegalStateException();
            }
        }

        boolean isRoot(int st) {
            return st == SUB_ROOT_UNKNOWN || st == SUB_ROOT_JNI_GLOBAL || st == SUB_ROOT_JNI_LOCAL ||
                    st == SUB_ROOT_JAVA_FRAME || st == SUB_ROOT_NATIVE_STACK || st == SUB_ROOT_STICKY_CLASS ||
                    st == SUB_ROOT_THREAD_BLOCK || st == SUB_ROOT_MONITOR_USED || st == SUB_ROOT_THREAD_OBJ ||
                    st == SUB_ROOT_INTERNED_STRING || st == SUB_ROOT_FINALIZING || st == SUB_ROOT_DEBUGGER ||
                    st == SUB_ROOT_REFERENCE_CLEANUP || st == SUB_ROOT_VM_INTERNAL || st == SUB_ROOT_JNI_MONITOR;
        }

        long readInstance(long p) throws IOException {
            long oid = getId(p); p += this.idSize;
            p += 4; // stack serial
            long cid = getId(p); p += this.idSize;
            int nbytes = this.buf.getInt((int) p); p += 4;
            long payload = p;
            this.ids.add(oid);
            this.classKeys.add(classKeyFor(cid));
            this.sizes.add(nbytes & 0xffffffffL);
            this.kinds.add((byte) 0);
            int count = 0;
            for (int off : refOffsets(cid)) {
                if (off + this.idSize <= nbytes) {
                    long ref = getId(payload + off);
                    if (ref != 0) {
                        this.rawRefs.add(ref);
                        count++;
                    }
                }
            }
            this.refCounts.add(count);
            return payload + (nbytes & 0xffffffffL);
        }

        long readObjArray(long p) throws IOException {
            long oid = getId(p); p += this.idSize;
            p += 4;
            int n = this.buf.getInt((int) p); p += 4;
            long cid = getId(p); p += this.idSize;
            this.ids.add(oid);
            this.classKeys.add(classKeyFor(cid));
            this.sizes.add((long) n * this.idSize);
            this.kinds.add((byte) 1);
            int count = 0;
            for (int i = 0; i < n; i++) {
                long ref = getId(p);
                p += this.idSize;
                if (ref != 0) {
                    this.rawRefs.add(ref);
                    count++;
                }
            }
            this.refCounts.add(count);
            return p;
        }

        long readPrimArray(long p) throws IOException {
            long oid = getId(p); p += this.idSize;
            p += 4;
            int n = this.buf.getInt((int) p); p += 4;
            int et = this.buf.get((int) p) & 0xff; p += 1;
            if (et < 0 || et >= PRIM_SIZE.length || PRIM_SIZE[et] == 0) {
                throw new IOException("unknown primitive array type " + et);
            }
            int key = this.primKeyStart + primIndexOf(et);
            this.ids.add(oid);
            this.classKeys.add(key);
            this.sizes.add((long) n * PRIM_SIZE[et]);
            this.kinds.add((byte) 2);
            this.refCounts.add(0);
            return p + (long) n * PRIM_SIZE[et];
        }

        int primIndexOf(int et) {
            switch (et) {
                case 4: return 0;
                case 5: return 1;
                case 6: return 2;
                case 7: return 3;
                case 8: return 4;
                case 9: return 5;
                case 10: return 6;
                case 11: return 7;
                default: return 0;
            }
        }

        // -----------------------------------------------------------------
        // Graph and dominators
        // -----------------------------------------------------------------

        HeapSummary analyseGraph() {
            int n = this.ids.size();
            long[] nodeIds = this.ids.toArray();
            int[] nodeClass = this.classKeys.toArray();
            long[] nodeSize = this.sizes.toArray();
            byte[] nodeKind = this.kinds.toArray();

            // sort ids with node index payload for lookup
            long[] sortedIds = Arrays.copyOf(nodeIds, n);
            int[] sortedIndex = new int[n];
            for (int i = 0; i < n; i++) sortedIndex[i] = i;
            sortPairs(sortedIds, sortedIndex, 0, n - 1);

            // build CSR forward edges
            int[] offsets = new int[n + 1];
            long totalRefs = this.rawRefs.size();
            int[] targets = new int[(int) totalRefs];
            int rawPos = 0;
            int valid = 0;
            for (int i = 0; i < n; i++) {
                offsets[i] = valid;
                int count = this.refCounts.get(i);
                for (int j = 0; j < count; j++) {
                    long raw = this.rawRefs.get(rawPos++);
                    int target = findNode(sortedIds, sortedIndex, raw);
                    if (target >= 0) {
                        targets[valid++] = target;
                    }
                }
            }
            offsets[n] = valid;

            // map roots
            int[] roots = new int[this.rootIds.size()];
            int rootCount = 0;
            for (int i = 0; i < this.rootIds.size(); i++) {
                long raw = this.rootIds.get(i);
                if (raw == 0) continue;
                int node = findNode(sortedIds, sortedIndex, raw);
                if (node >= 0) roots[rootCount++] = node;
            }
            roots = Arrays.copyOf(roots, rootCount);

            // reverse CSR (vroot = n); each root receives in addition the virtual root as predecessor
            int[] revCounts = new int[n];
            for (int i = 0; i < n; i++) {
                for (int e = offsets[i]; e < offsets[i + 1]; e++) {
                    revCounts[targets[e]]++;
                }
            }
            for (int root : roots) {
                revCounts[root]++;
            }
            int[] revOffsets = new int[n + 1];
            for (int i = 0; i < n; i++) {
                revOffsets[i + 1] = revOffsets[i] + revCounts[i];
            }
            int[] revPreds = new int[revOffsets[n]];
            int[] revFill = Arrays.copyOf(revOffsets, revOffsets.length);
            for (int i = 0; i < n; i++) {
                for (int e = offsets[i]; e < offsets[i + 1]; e++) {
                    int t = targets[e];
                    revPreds[revFill[t]++] = i;
                }
            }
            for (int root : roots) {
                revPreds[revFill[root]++] = n; // virtual root
            }
            revCounts = null;

            // DFS from virtual root
            int[] dfn = new int[n + 1];
            Arrays.fill(dfn, -1);
            int[] vertex = new int[n + 1];
            int[] parent = new int[n + 1];
            int[] stackNodes = new int[n + 1];
            int[] stackPos = new int[n + 1];
            int sp = 0;
            int T = 1;
            dfn[n] = 0;
            vertex[0] = n;
            parent[0] = -1;
            stackNodes[0] = n;
            stackPos[0] = 0;
            while (sp >= 0) {
                int v = stackNodes[sp];
                int pos = stackPos[sp];
                int w = -1;
                if (v == n) {
                    if (pos < rootCount) {
                        w = roots[pos];
                        stackPos[sp] = pos + 1;
                    } else {
                        sp--;
                        continue;
                    }
                } else {
                    int end = offsets[v + 1];
                    if (offsets[v] + pos < end) {
                        w = targets[offsets[v] + pos];
                        stackPos[sp] = pos + 1;
                    } else {
                        sp--;
                        continue;
                    }
                }
                if (dfn[w] == -1) {
                    dfn[w] = T;
                    vertex[T] = w;
                    parent[T] = dfn[v];
                    T++;
                    sp++;
                    stackNodes[sp] = w;
                    stackPos[sp] = 0;
                }
            }
            int reachable = T - 1;

            // Lengauer-Tarjan
            int[] semi = new int[T];
            int[] label = new int[T];
            int[] ancestor = new int[T];
            int[] idom = new int[T];
            int[] bucketHead = new int[T];
            int[] bucketNext = new int[T];
            for (int i = 0; i < T; i++) {
                semi[i] = i;
                label[i] = i;
                ancestor[i] = -1;
                idom[i] = -1;
                bucketHead[i] = -1;
                bucketNext[i] = -1;
            }
            int[] evalStack = new int[T];
            for (int w = T - 1; w >= 1; w--) {
                int node = vertex[w];
                int sw = semi[w];
                int pStart = revOffsets[node];
                int pEnd = revOffsets[node + 1];
                for (int pi = pStart; pi < pEnd; pi++) {
                    int pn = revPreds[pi];
                    int v = pn == n ? 0 : dfn[pn];
                    if (v < 0) continue;
                    int u = eval(v, ancestor, label, semi, evalStack);
                    if (semi[u] < sw) sw = semi[u];
                }
                semi[w] = sw;
                bucketNext[w] = bucketHead[sw];
                bucketHead[sw] = w;
                int pw = parent[w];
                ancestor[w] = pw;
                int v = bucketHead[pw];
                bucketHead[pw] = -1;
                while (v != -1) {
                    int nxt = bucketNext[v];
                    int u = eval(v, ancestor, label, semi, evalStack);
                    idom[v] = semi[u] < semi[v] ? u : pw;
                    v = nxt;
                }
            }
            for (int w = 1; w < T; w++) {
                if (idom[w] != semi[w]) {
                    idom[w] = idom[idom[w]];
                }
            }
            idom[0] = -1;

            // retained sizes
            long[] retained = new long[T];
            long reachableShallow = 0;
            for (int w = 0; w < T; w++) {
                int node = vertex[w];
                long s = node == n ? 0 : nodeSize[node];
                retained[w] = s;
                if (w > 0) reachableShallow += s;
            }
            for (int w = T - 1; w >= 1; w--) {
                retained[idom[w]] += retained[w];
            }

            return buildSummary(n, nodeIds, nodeClass, nodeSize, nodeKind, roots, T, dfn, vertex, idom, retained, reachableShallow);
        }

        int eval(int v, int[] ancestor, int[] label, int[] semi, int[] stack) {
            if (ancestor[v] == -1) return v;
            int top = 0;
            int x = v;
            while (true) {
                int ax = ancestor[x];
                if (ax == -1) break;
                int aax = ancestor[ax];
                if (aax == -1) break;
                stack[top++] = x;
                x = ax;
            }
            while (top > 0) {
                int xx = stack[--top];
                int a = ancestor[xx];
                if (semi[label[a]] < semi[label[xx]]) {
                    label[xx] = label[a];
                }
                ancestor[xx] = ancestor[a];
            }
            return label[v];
        }

        HeapSummary buildSummary(int n, long[] nodeIds, int[] nodeClass, long[] nodeSize, byte[] nodeKind,
                                 int[] roots, int T, int[] dfn, int[] vertex, int[] idom, long[] retained,
                                 long reachableShallow) {
            HeapSummary summary = new HeapSummary();
            summary.file = this.file.toString();
            summary.idSize = this.idSize;
            summary.timestampMs = this.timestampMs;
            summary.nodeCount = n;
            summary.reachableCount = T - 1;
            summary.unreachableCount = n - (T - 1);
            summary.reachableShallowBytes = reachableShallow;

            // represented class names for class objects
            // dom children CSR for top object exclusive children
            int[] childCount = new int[T];
            for (int w = 1; w < T; w++) childCount[idom[w]]++;
            int[] childOffsets = new int[T + 1];
            for (int i = 0; i < T; i++) childOffsets[i + 1] = childOffsets[i] + childCount[i];
            int[] childList = new int[T - 1];
            int[] fill = Arrays.copyOf(childOffsets, T + 1);
            for (int w = 1; w < T; w++) {
                childList[fill[idom[w]]++] = w;
            }

            Map<Integer, ClassStat> classStats = new HashMap<>();
            Map<String, SourceStat> sourceStats = new HashMap<>();
            Map<String, LoaderStat> loaderStats = new HashMap<>();
            java.util.Set<Long> neededLoaderIds = new java.util.HashSet<>();
            for (Long loaderId : this.classLoaderIds) {
                if (loaderId != null && loaderId != 0L) neededLoaderIds.add(loaderId);
            }
            Map<Long, String> loaderClassNames = new HashMap<>();

            PriorityQueue<ObjectHandle> topHeap = new PriorityQueue<>(Comparator.comparingLong(h -> h.retained));
            PriorityQueue<ArrayHandle> arrayHeap = new PriorityQueue<>(Comparator.comparingLong(h -> h.shallow));
            PriorityQueue<CacheHandle> cacheHeap = new PriorityQueue<>(Comparator.comparingLong(h -> h.retained));

            long totalObjects = 0;
            for (int w = 1; w < T; w++) {
                int node = vertex[w];
                byte kind = nodeKind[node];
                int key = nodeClass[node];
                long shallow = nodeSize[node];
                long ret = retained[w];
                String rawClass = key >= 0 && key < this.classNames.size() ? this.classNames.get(key) : "<unknown>";
                String displayClass;
                if (kind == 3) {
                    String represented = this.classObjIdToName.get(nodeIds[node]);
                    displayClass = represented == null ? "java.lang.Class" : "java.lang.Class<" + prettyClassName(represented) + ">";
                } else {
                    displayClass = prettyClassName(rawClass);
                }
                String source = this.sourceFor(displayClass, kind, rawClass);
                if (neededLoaderIds.contains(nodeIds[node])) {
                    loaderClassNames.put(nodeIds[node], displayClass);
                }
                if (kind != 3) {
                    ClassStat cs = classStats.get(key);
                    if (cs == null) {
                        cs = new ClassStat();
                        cs.className = displayClass;
                        cs.source = source;
                        classStats.put(key, cs);
                    }
                    cs.count++;
                    cs.shallowBytes += shallow;
                    totalObjects++;
                    // attribute retained to the top object of a dominator chain of the same class
                    int parentDfn = idom[w];
                    boolean topOfChain = parentDfn <= 0 || nodeClass[vertex[parentDfn]] != key || nodeKind[vertex[parentDfn]] == 3;
                    if (topOfChain) {
                        cs.retainedBytes += ret;
                    }
                }
                SourceStat ss = sourceStats.get(source);
                if (ss == null) {
                    ss = new SourceStat();
                    ss.source = source;
                    sourceStats.put(source, ss);
                }
                ss.count++;
                ss.shallowBytes += shallow;
                int parentDfn2 = idom[w];
                boolean sourceTop = parentDfn2 <= 0 || !source.equals(this.sourceForNode(vertex[parentDfn2], nodeIds, nodeClass, nodeKind));
                if (sourceTop) ss.retainedBytes += ret;

                long loaderId = (kind == 3 || key < 0 || key >= this.classLoaderIds.size()) ? 0L : this.classLoaderIds.get(key);
                String loaderKey = loaderId == 0 ? "bootstrap" : "loader#" + loaderId;
                LoaderStat ls = loaderStats.get(loaderKey);
                if (ls == null) {
                    ls = new LoaderStat();
                    ls.loaderId = loaderKey;
                    ls.loaderClass = "unknown";
                    loaderStats.put(loaderKey, ls);
                }
                ls.count++;
                ls.shallowBytes += shallow;

                if (kind == 1 || kind == 2) {
                    long elements = kind == 1 ? shallow / Math.max(1, this.idSize) : elementCount(displayClass, shallow);
                    ArrayHandle ah = new ArrayHandle(nodeIds[node], displayClass, source, elements, shallow, w);
                    if (arrayHeap.size() < this.topObjects) {
                        arrayHeap.add(ah);
                    } else if (arrayHeap.peek().shallow < shallow) {
                        arrayHeap.poll();
                        arrayHeap.add(ah);
                    }
                }
                if (kind == 3) {
                    String represented = this.classObjIdToName.get(nodeIds[node]);
                    ClassInfo info = this.classInfos.get(nodeIds[node]);
                    CacheHandle ch = new CacheHandle(nodeIds[node],
                            represented == null ? displayClass : "java.lang.Class<" + prettyClassName(represented) + ">",
                            "Class Objects", ret, info == null ? 0 : info.staticRefs.length, w);
                    if (cacheHeap.size() < 30) {
                        cacheHeap.add(ch);
                    } else if (cacheHeap.peek().retained < ret) {
                        cacheHeap.poll();
                        cacheHeap.add(ch);
                    }
                }

                ObjectHandle oh = new ObjectHandle(nodeIds[node], displayClass, source, shallow, ret, w);
                if (topHeap.size() < this.topObjects) {
                    topHeap.add(oh);
                } else if (topHeap.peek().retained < ret) {
                    topHeap.poll();
                    topHeap.add(oh);
                }
            }

            // fill maps
            for (ClassStat cs : classStats.values()) {
                ClassStat existing = summary.classes.get(cs.className);
                if (existing == null) {
                    summary.classes.put(cs.className, cs);
                } else {
                    existing.count += cs.count;
                    existing.shallowBytes += cs.shallowBytes;
                    existing.retainedBytes += cs.retainedBytes;
                }
            }
            for (SourceStat ss : sourceStats.values()) summary.sources.put(ss.source, ss);
            for (LoaderStat ls : loaderStats.values()) {
                if (ls.loaderId.startsWith("loader#")) {
                    try {
                        long id = Long.parseLong(ls.loaderId.substring("loader#".length()));
                        String cls = loaderClassNames.get(id);
                        ls.loaderClass = cls == null ? "unknown" : cls;
                    } catch (NumberFormatException ignored) {
                        ls.loaderClass = "unknown";
                    }
                }
                summary.loaders.put(ls.loaderId, ls);
            }
            summary.totalObjects = totalObjects;

            List<ObjectHandle> topList = new ArrayList<>(topHeap);
            topList.sort((a, b) -> Long.compare(b.retained, a.retained));
            for (ObjectHandle h : topList) {
                ObjectStat stat = new ObjectStat();
                stat.objectId = h.objectId;
                stat.className = h.className;
                stat.source = h.source;
                stat.shallowBytes = h.shallow;
                stat.retainedBytes = h.retained;
                int cur = h.dfn;
                int depth = 0;
                while (cur > 0 && depth < 12) {
                    int node = vertex[cur];
                    ChainEntry ce = new ChainEntry();
                    ce.objectId = nodeIds[node];
                    ce.className = classNameOf(node, nodeIds, nodeClass, nodeKind);
                    ce.shallowBytes = nodeSize[node];
                    ce.retainedBytes = retained[cur];
                    stat.dominatorChain.add(ce);
                    cur = idom[cur];
                    depth++;
                }
                // top immediate dominated children
                int cs = childOffsets[h.dfn];
                int ce = childOffsets[h.dfn + 1];
                List<ObjectHandle> childHandles = new ArrayList<>();
                for (int c = cs; c < ce; c++) {
                    int childDfn = childList[c];
                    int childNode = vertex[childDfn];
                    childHandles.add(new ObjectHandle(nodeIds[childNode], classNameOf(childNode, nodeIds, nodeClass, nodeKind),
                            sourceForNode(childNode, nodeIds, nodeClass, nodeKind), nodeSize[childNode], retained[childDfn], childDfn));
                }
                childHandles.sort((a, b) -> Long.compare(b.retained, a.retained));
                for (int i = 0; i < Math.min(5, childHandles.size()); i++) {
                    ObjectHandle ch = childHandles.get(i);
                    ObjectStat child = new ObjectStat();
                    child.objectId = ch.objectId;
                    child.className = ch.className;
                    child.source = ch.source;
                    child.shallowBytes = ch.shallow;
                    child.retainedBytes = ch.retained;
                    stat.topChildren.add(child);
                }
                summary.topRetained.add(stat);
            }

            List<ArrayHandle> arrays = new ArrayList<>(arrayHeap);
            arrays.sort((a, b) -> Long.compare(b.shallow, a.shallow));
            for (ArrayHandle h : arrays) {
                ArrayStat stat = new ArrayStat();
                stat.objectId = h.objectId;
                stat.className = h.className;
                stat.source = h.source;
                stat.elements = h.elements;
                stat.shallowBytes = h.shallow;
                summary.biggestArrays.add(stat);
            }

            List<CacheHandle> caches = new ArrayList<>(cacheHeap);
            caches.sort((a, b) -> Long.compare(b.retained, a.retained));
            for (CacheHandle h : caches) {
                StaticCacheStat stat = new StaticCacheStat();
                stat.objectId = h.objectId;
                stat.className = h.className;
                stat.source = h.source;
                stat.retainedBytes = h.retained;
                stat.staticRefs = h.staticRefs;
                summary.staticCaches.add(stat);
            }
            return summary;
        }

        long elementCount(String className, long shallow) {
            if (className.equals("boolean[]") || className.equals("byte[]")) return shallow;
            if (className.equals("char[]") || className.equals("short[]")) return shallow / 2;
            if (className.equals("int[]") || className.equals("float[]")) return shallow / 4;
            if (className.equals("long[]") || className.equals("double[]")) return shallow / 8;
            return 0;
        }

        String prettyClassName(String raw) {
            if (raw == null || raw.isEmpty()) return "<unknown>";
            if (raw.charAt(0) != '[') return raw;
            int dims = 0;
            int i = 0;
            while (i < raw.length() && raw.charAt(i) == '[') {
                dims++;
                i++;
            }
            String base;
            if (i >= raw.length()) {
                base = "?";
            } else {
                char c = raw.charAt(i);
                switch (c) {
                    case 'L': {
                        int end = raw.indexOf(';', i + 1);
                        base = raw.substring(i + 1, end < 0 ? raw.length() : end);
                        break;
                    }
                    case 'Z': base = "boolean"; break;
                    case 'B': base = "byte"; break;
                    case 'C': base = "char"; break;
                    case 'S': base = "short"; break;
                    case 'I': base = "int"; break;
                    case 'J': base = "long"; break;
                    case 'F': base = "float"; break;
                    case 'D': base = "double"; break;
                    default: base = raw.substring(i);
                }
            }
            StringBuilder sb = new StringBuilder(base);
            for (int d = 0; d < dims; d++) sb.append("[]");
            return sb.toString();
        }

        String classNameOf(int node, long[] nodeIds, int[] nodeClass, byte[] nodeKind) {
            if (nodeKind[node] == 3) {
                String represented = this.classObjIdToName.get(nodeIds[node]);
                return represented == null ? "java.lang.Class" : "java.lang.Class<" + prettyClassName(represented) + ">";
            }
            int k = nodeClass[node];
            return k >= 0 && k < this.classNames.size() ? prettyClassName(this.classNames.get(k)) : "<unknown>";
        }

        String sourceForNode(int node, long[] nodeIds, int[] nodeClass, byte[] nodeKind) {
            return this.sourceFor(classNameOf(node, nodeIds, nodeClass, nodeKind), nodeKind[node],
                    nodeClass[node] >= 0 && nodeClass[node] < this.classNames.size() ? this.classNames.get(nodeClass[node]) : "<unknown>");
        }

        String sourceFor(String displayClass, byte kind, String rawClass) {
            if (kind == 3) return "Class Objects";
            if (displayClass.endsWith("[]")) {
                String base = displayClass;
                while (base.endsWith("[]")) {
                    base = base.substring(0, base.length() - 2);
                }
                if (base.equals("boolean") || base.equals("byte") || base.equals("char") || base.equals("short") ||
                        base.equals("int") || base.equals("long") || base.equals("float") || base.equals("double")) {
                    return "Primitive Arrays";
                }
                return DeepAnalysis.classifySource(base, this.classSources);
            }
            return DeepAnalysis.classifySource(displayClass, this.classSources);
        }

        int findNode(long[] sortedIds, int[] sortedIndex, long raw) {
            int lo = 0, hi = sortedIds.length - 1;
            while (lo <= hi) {
                int mid = (lo + hi) >>> 1;
                long v = sortedIds[mid];
                if (v < raw) {
                    lo = mid + 1;
                } else if (v > raw) {
                    hi = mid - 1;
                } else {
                    return sortedIndex[mid];
                }
            }
            return -1;
        }

        void sortPairs(long[] keys, int[] values, int lo, int hi) {
            while (lo < hi) {
                if (hi - lo < 16) {
                    for (int i = lo + 1; i <= hi; i++) {
                        long k = keys[i];
                        int v = values[i];
                        int j = i - 1;
                        while (j >= lo && keys[j] > k) {
                            keys[j + 1] = keys[j];
                            values[j + 1] = values[j];
                            j--;
                        }
                        keys[j + 1] = k;
                        values[j + 1] = v;
                    }
                    return;
                }
                int mid = (lo + hi) >>> 1;
                // median of three
                if (keys[mid] < keys[lo]) { swap(keys, values, mid, lo); }
                if (keys[hi] < keys[lo]) { swap(keys, values, hi, lo); }
                if (keys[hi] < keys[mid]) { swap(keys, values, hi, mid); }
                long pivot = keys[mid];
                int i = lo, j = hi;
                while (i <= j) {
                    while (keys[i] < pivot) i++;
                    while (keys[j] > pivot) j--;
                    if (i <= j) {
                        swap(keys, values, i, j);
                        i++;
                        j--;
                    }
                }
                if (j - lo < hi - i) {
                    if (lo < j) sortPairs(keys, values, lo, j);
                    lo = i;
                } else {
                    if (i < hi) sortPairs(keys, values, i, hi);
                    hi = j;
                }
            }
        }

        void swap(long[] keys, int[] values, int a, int b) {
            long k = keys[a]; keys[a] = keys[b]; keys[b] = k;
            int v = values[a]; values[a] = values[b]; values[b] = v;
        }
    }

    private static final class ObjectHandle {
        final long objectId;
        final String className;
        final String source;
        final long shallow;
        final long retained;
        final int dfn;

        ObjectHandle(long objectId, String className, String source, long shallow, long retained, int dfn) {
            this.objectId = objectId;
            this.className = className;
            this.source = source;
            this.shallow = shallow;
            this.retained = retained;
            this.dfn = dfn;
        }
    }

    private static final class ArrayHandle {
        final long objectId;
        final String className;
        final String source;
        final long elements;
        final long shallow;
        final int dfn;

        ArrayHandle(long objectId, String className, String source, long elements, long shallow, int dfn) {
            this.objectId = objectId;
            this.className = className;
            this.source = source;
            this.elements = elements;
            this.shallow = shallow;
            this.dfn = dfn;
        }
    }

    private static final class CacheHandle {
        final long objectId;
        final String className;
        final String source;
        final long retained;
        final int staticRefs;
        final int dfn;

        CacheHandle(long objectId, String className, String source, long retained, int staticRefs, int dfn) {
            this.objectId = objectId;
            this.className = className;
            this.source = source;
            this.retained = retained;
            this.staticRefs = staticRefs;
            this.dfn = dfn;
        }
    }

    // small primitive growable arrays
    private static final class LongList {
        private long[] a = new long[1024];
        private int n;
        void add(long v) {
            if (this.n == this.a.length) this.a = Arrays.copyOf(this.a, this.a.length * 2);
            this.a[this.n++] = v;
        }
        long get(int i) { return this.a[i]; }
        int size() { return this.n; }
        long[] toArray() { return Arrays.copyOf(this.a, this.n); }
    }

    private static final class IntList {
        private int[] a = new int[1024];
        private int n;
        void add(int v) {
            if (this.n == this.a.length) this.a = Arrays.copyOf(this.a, this.a.length * 2);
            this.a[this.n++] = v;
        }
        int get(int i) { return this.a[i]; }
        int size() { return this.n; }
        int[] toArray() { return Arrays.copyOf(this.a, this.n); }
    }

    private static final class ByteList {
        private byte[] a = new byte[1024];
        private int n;
        void add(byte v) {
            if (this.n == this.a.length) this.a = Arrays.copyOf(this.a, this.a.length * 2);
            this.a[this.n++] = v;
        }
        byte get(int i) { return this.a[i]; }
        int size() { return this.n; }
        byte[] toArray() { return Arrays.copyOf(this.a, this.n); }
    }
}
