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

package me.lucko.spark.common.sampler.deep;

import me.lucko.spark.common.sampler.SamplerMode;
import me.lucko.spark.common.sampler.ThreadGrouper;
import me.lucko.spark.common.sampler.async.AsyncStackTraceElement;
import me.lucko.spark.common.sampler.async.ProfileSegment;
import me.lucko.spark.proto.SparkDeepProtos;

import java.lang.management.ThreadInfo;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Accumulates the deep sample data for one sampler: fine-grained sample buckets,
 * slow-tick sample trees, allocation rate/class statistics, lock statistics,
 * thread state totals and native leaf statistics.
 *
 * <p>Only the tick producer bypasses the accumulator monitor; the async-profiler JFR parser runs on a
 * background worker, while the Java sampler inserts from its worker pool.</p>
 */
final class DeepSampleAccumulator {

    private final DeepProfileConfig config;
    private final DeepFrameTable frames = new DeepFrameTable();
    private final long startNanos;
    private final long resolutionMs;
    private final SamplerMode mode;
    private final boolean ignoreSleeping;
    private final ThreadGrouper threadGrouper;
    private final boolean cpuEvent;

    private final Map<Long, BucketBuilder> sampleBuckets = new HashMap<>();
    private final ArrayDeque<PendingSlowSample> pendingSlowSamples = new ArrayDeque<>();
    private final List<SlowTickInterval> slowIntervals = new ArrayList<>();
    private final Map<Integer, SlowTickBuilder> slowTicks = new TreeMap<>();
    private final Map<String, StateStat> threadStates = new LinkedHashMap<>();
    private final TreeMap<Long, AllocBucketBuilder> allocBuckets = new TreeMap<>();
    private final Map<String, AllocClassStat> allocClasses = new HashMap<>();
    private final Map<String, LockClassStat> lockClasses = new HashMap<>();
    private final Map<String, NativeStat> nativeStats = new HashMap<>();

    // One producer serialized by the collector. Consumers are serialized by
    // this accumulator. Hold >1 minute of ticks at 20 TPS between JFR parses.
    static final int QUEUE_CAPACITY = 2048;
    private final AtomicReferenceArray<SlowTickInterval> pendingTicks = new AtomicReferenceArray<>(QUEUE_CAPACITY);
    private int producer;
    private int consumer;
    private volatile long queueOverflows;
    private long maxQueueNanos;

    private long rawSamples;
    private long recordedSamples;
    private long droppedSamples;
    private long slowTickStacksDropped;
    private long slowTicksDropped;
    private long invalidSampleTimes;

    DeepSampleAccumulator(DeepProfileConfig config, SamplerMode mode, ThreadGrouper threadGrouper,
                          boolean ignoreSleeping, long startNanos, boolean cpuEvent) {
        this.config = config;
        this.mode = mode;
        this.threadGrouper = threadGrouper;
        this.ignoreSleeping = ignoreSleeping;
        this.cpuEvent = cpuEvent;
        this.startNanos = startNanos;
        this.resolutionMs = config.deepResolutionMs();
    }

    // ---------------------------------------------------------------------
    // Recording
    // ---------------------------------------------------------------------

    synchronized void recordAsyncSample(ProfileSegment segment, long value, String allocatedClassName, boolean executionEvent) {
        drainPendingTicks();
        this.rawSamples++;

        if (executionEvent && this.ignoreSleeping && isSleeping(segment)) {
            return;
        }

        AsyncStackTraceElement[] stack = segment.getStackTrace();
        if (stack == null || stack.length == 0) {
            return;
        }

        String thread = safe(segment.getThreadName());
        String group = this.threadGrouper.getGroup(segment.getNativeThreadId() & 0xffffffffL, thread);
        // cpu/ctimer profiles are on-CPU time by definition; async-profiler's
        // jdk.ExecutionSample for those events carries DEFAULT/unknown state.
        String state = executionEvent ? (this.cpuEvent ? "CPU" : normalizeState(segment.getThreadState())) : "UNKNOWN";
        long offsetMs = toOffsetMs(segment.getTime());
        int[] frameIds = this.frames.ids(stack);

        if (executionEvent) {
            recordThreadState(thread, group, state, value, 1);
            if (isNativeFrame(stack[0])) {
                recordNative(stack[0], value, 1);
            }
        }

        if (addToBucket(offsetMs, thread, group, state, frameIds, value, 1)) {
            this.recordedSamples++;
        }

        if (this.mode == SamplerMode.EXECUTION && this.config.slowTickSamples()) {
            recordSlowTickSample(segment.getTime(), thread, group, state, frameIds, value, 1);
        } else if (this.mode == SamplerMode.ALLOCATION) {
            recordAllocationBucket(offsetMs, thread, group, value);
            if (allocatedClassName != null) {
                recordAllocationClass(allocatedClassName, value);
            }
        } else if (this.mode == SamplerMode.LOCK && allocatedClassName != null) {
            recordLockClass(allocatedClassName, value);
        }
    }

    synchronized void recordJavaDump(ThreadInfo[] threadDumps, long sampleTimeNanos, long valueUs) {
        drainPendingTicks();
        if (threadDumps == null) {
            return;
        }
        long offsetMs = toOffsetMs(sampleTimeNanos);
        for (ThreadInfo info : threadDumps) {
            if (info == null || info.getThreadName() == null || info.getStackTrace() == null) {
                continue;
            }
            this.rawSamples++;

            if (this.ignoreSleeping && isSleeping(info)) {
                continue;
            }

            StackTraceElement[] stack = info.getStackTrace();
            if (stack.length == 0) {
                continue;
            }

            String thread = safe(info.getThreadName());
            String group = this.threadGrouper.getGroup(info.getThreadId(), thread);
            String state = info.getThreadState() == null ? "UNKNOWN" : normalizeState(info.getThreadState().name());
            int[] frameIds = this.frames.ids(stack);

            recordThreadState(thread, group, state, valueUs, 1);
            if (stack[0].isNativeMethod()) {
                recordNativeFrame(stack[0].getClassName() + "." + stack[0].getMethodName(), valueUs, 1);
            }
            if (addToBucket(offsetMs, thread, group, state, frameIds, valueUs, 1)) {
                this.recordedSamples++;
            }
            if (this.config.slowTickSamples()) {
                // The Java sampler processes samples during the tick, while the
                // tick-end callback (and thus the slow interval) arrives after it.
                // Keep a bounded window of likely-relevant samples so a slow
                // tick can be attributed retrospectively at registration time.
                if (findSlowInterval(sampleTimeNanos) != null) {
                    recordSlowTickSample(sampleTimeNanos, thread, group, state, frameIds, valueUs, 1);
                } else if (isLikelySlowTickSample(thread, state)) {
                    addPendingSlowSample(sampleTimeNanos, thread, group, state, frameIds, valueUs, 1);
                }
            }
        }
    }

    private static final int MAX_PENDING_SLOW_SAMPLES = 50_000;
    private static final long PENDING_SLOW_RETENTION_NANOS = 10_000_000_000L;

    private boolean isLikelySlowTickSample(String thread, String state) {
        if (thread != null && thread.contains("Server thread")) {
            return true;
        }
        return !("WAITING".equals(state) || "TIMED_WAITING".equals(state) || "NEW".equals(state));
    }

    private void addPendingSlowSample(long sampleTimeNanos, String thread, String group, String state,
                                      int[] frameIds, double value, int count) {
        long cutoff = sampleTimeNanos - PENDING_SLOW_RETENTION_NANOS;
        while (!this.pendingSlowSamples.isEmpty() && this.pendingSlowSamples.peekFirst().timeNanos < cutoff) {
            this.pendingSlowSamples.removeFirst();
        }
        while (this.pendingSlowSamples.size() >= MAX_PENDING_SLOW_SAMPLES) {
            this.pendingSlowSamples.removeFirst();
        }
        this.pendingSlowSamples.addLast(new PendingSlowSample(sampleTimeNanos, thread, group, state, frameIds, value, count));
    }

    private void attributePendingSlowSamples(SlowTickInterval interval) {
        if (this.pendingSlowSamples.isEmpty()) {
            return;
        }
        SlowTickBuilder tick = this.slowTicks.get(interval.tick);
        if (tick == null) {
            return;
        }
        Iterator<PendingSlowSample> it = this.pendingSlowSamples.iterator();
        while (it.hasNext()) {
            PendingSlowSample ps = it.next();
            if (ps.timeNanos < interval.startNanos) {
                it.remove();
                continue;
            }
            if (ps.timeNanos <= interval.endNanos) {
                addSlowTickSample(tick, ps.thread, ps.group, ps.state, ps.frameIds, ps.value, ps.count);
                it.remove();
            }
        }
    }

    void registerSlowTick(int tick, long startNanos, long endNanos, long offsetMs, double durationMs) {
        int slot = this.producer;
        if (this.pendingTicks.get(slot) != null) {
            this.queueOverflows++;
            return;
        }
        this.pendingTicks.set(slot, new SlowTickInterval(tick, startNanos, endNanos, offsetMs, durationMs));
        this.producer = (slot + 1) % QUEUE_CAPACITY;
    }

    private void drainPendingTicks() {
        SlowTickInterval interval;
        while ((interval = this.pendingTicks.get(this.consumer)) != null) {
            this.pendingTicks.set(this.consumer, null);
            this.consumer = (this.consumer + 1) % QUEUE_CAPACITY;
            this.maxQueueNanos = Math.max(this.maxQueueNanos, System.nanoTime() - interval.endNanos);
            attributeInterval(interval);
        }
    }

    private void attributeInterval(SlowTickInterval interval) {
        int tick = interval.tick;
        long startNanos = interval.startNanos;
        if (this.slowTicks.size() >= this.config.maxSlowTicks()) {
            this.slowTicksDropped++;
            return;
        }
        if (this.slowTicks.containsKey(tick)) {
            return;
        }
        // ticks are chronological, but protect against out-of-order callbacks
        if (this.slowIntervals.isEmpty() || this.slowIntervals.get(this.slowIntervals.size() - 1).startNanos <= startNanos) {
            this.slowIntervals.add(interval);
        } else {
            int i = this.slowIntervals.size();
            while (i > 0 && this.slowIntervals.get(i - 1).startNanos > startNanos) {
                i--;
            }
            this.slowIntervals.add(i, interval);
        }
        this.slowTicks.put(tick, new SlowTickBuilder(tick, interval.offsetMs, interval.durationMs));
        attributePendingSlowSamples(interval);
    }

    synchronized void pruneBefore(long cutoffOffsetMs) {
        drainPendingTicks();
        this.sampleBuckets.keySet().removeIf(offset -> offset < cutoffOffsetMs);
        if (!this.allocBuckets.isEmpty()) {
            this.allocBuckets.headMap(cutoffOffsetMs, false).clear();
        }
        this.slowTicks.entrySet().removeIf(e -> {
            boolean remove = e.getValue().offsetMs < cutoffOffsetMs;
            if (remove) {
                // the interval list is pruned below as well
                return true;
            }
            return false;
        });
        Iterator<SlowTickInterval> it = this.slowIntervals.iterator();
        while (it.hasNext()) {
            long offset = it.next().offsetMs;
            if (offset < cutoffOffsetMs) {
                it.remove();
            }
        }
        long cutoffNanos = this.startNanos + cutoffOffsetMs * 1_000_000L;
        while (!this.pendingSlowSamples.isEmpty() && this.pendingSlowSamples.peekFirst().timeNanos < cutoffNanos) {
            this.pendingSlowSamples.removeFirst();
        }
    }

    private boolean addToBucket(long offsetMs, String thread, String group, String state, int[] frameIds, double value, int count) {
        long bucketStart = (offsetMs / this.resolutionMs) * this.resolutionMs;
        if (bucketStart < 0) {
            bucketStart = 0;
        }
        BucketBuilder bucket = this.sampleBuckets.get(bucketStart);
        if (bucket == null) {
            bucket = new BucketBuilder();
            this.sampleBuckets.put(bucketStart, bucket);
        }
        SampleKey key = new SampleKey(thread, state, frameIds);
        MutableSample existing = bucket.entries.get(key);
        if (existing != null) {
            existing.value += value;
            existing.count += count;
            return true;
        }
        if (bucket.entries.size() >= this.config.maxSampleEntriesPerBucket()) {
            bucket.truncated = true;
            this.droppedSamples++;
            return false;
        }
        bucket.entries.put(key, new MutableSample(thread, group, state, frameIds, value, count));
        return true;
    }

    private void recordSlowTickSample(long sampleTimeNanos, String thread, String group, String state,
                                     int[] frameIds, double value, int count) {
        if (this.slowIntervals.isEmpty()) {
            return;
        }
        SlowTickInterval interval = findSlowInterval(sampleTimeNanos);
        if (interval == null) {
            return;
        }
        SlowTickBuilder tick = this.slowTicks.get(interval.tick);
        if (tick == null) {
            return;
        }
        addSlowTickSample(tick, thread, group, state, frameIds, value, count);
    }

    private void addSlowTickSample(SlowTickBuilder tick, String thread, String group, String state,
                                   int[] frameIds, double value, int count) {
        tick.totalSamples++;
        SampleKey key = new SampleKey(thread, state, frameIds);
        MutableSample existing = tick.entries.get(key);
        if (existing != null) {
            existing.value += value;
            existing.count += count;
            return;
        }
        if (tick.entries.size() >= this.config.maxSlowTickSamples()) {
            tick.truncated = true;
            this.slowTickStacksDropped++;
            return;
        }
        tick.entries.put(key, new MutableSample(thread, group, state, frameIds, value, count));
    }

    private static final class PendingSlowSample {
        final long timeNanos;
        final String thread;
        final String group;
        final String state;
        final int[] frameIds;
        final double value;
        final int count;

        PendingSlowSample(long timeNanos, String thread, String group, String state, int[] frameIds, double value, int count) {
            this.timeNanos = timeNanos;
            this.thread = thread;
            this.group = group;
            this.state = state;
            this.frameIds = frameIds;
            this.value = value;
            this.count = count;
        }
    }

    private SlowTickInterval findSlowInterval(long sampleTimeNanos) {
        int lo = 0;
        int hi = this.slowIntervals.size() - 1;
        int candidate = -1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            SlowTickInterval interval = this.slowIntervals.get(mid);
            if (interval.startNanos <= sampleTimeNanos) {
                candidate = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        if (candidate < 0) {
            return null;
        }
        SlowTickInterval interval = this.slowIntervals.get(candidate);
        if (sampleTimeNanos <= interval.endNanos) {
            return interval;
        }
        return null;
    }

    private void recordThreadState(String thread, String group, String state, double value, int count) {
        String key = thread + '\0' + group + '\0' + state;
        StateStat stat = this.threadStates.get(key);
        if (stat == null) {
            stat = new StateStat(thread, group, state);
            this.threadStates.put(key, stat);
        }
        stat.value += value;
        stat.samples += count;
    }

    private void recordAllocationBucket(long offsetMs, String thread, String group, double bytes) {
        long bucketStart = (offsetMs / 1000L) * 1000L;
        AllocBucketBuilder bucket = this.allocBuckets.get(bucketStart);
        if (bucket == null) {
            bucket = new AllocBucketBuilder(bucketStart);
            this.allocBuckets.put(bucketStart, bucket);
        }
        long value = (long) bytes;
        bucket.bytes += value;
        bucket.count++;
        bucket.threadBytes.put(thread, bucket.threadBytes.getOrDefault(thread, 0L) + value);
        bucket.groupBytes.put(group, bucket.groupBytes.getOrDefault(group, 0L) + value);
    }

    private void recordAllocationClass(String className, double bytes) {
        AllocClassStat stat = this.allocClasses.get(className);
        if (stat == null) {
            stat = new AllocClassStat(className);
            this.allocClasses.put(className, stat);
        }
        stat.bytes += (long) bytes;
        stat.count++;
    }

    private void recordLockClass(String className, double durationNanos) {
        LockClassStat stat = this.lockClasses.get(className);
        if (stat == null) {
            stat = new LockClassStat(className);
            this.lockClasses.put(className, stat);
        }
        stat.durationNanos += durationNanos;
        stat.count++;
    }

    private void recordNative(AsyncStackTraceElement frame, double value, int count) {
        String name = (frame.getClassName() == null ? "native" : frame.getClassName()) + "." +
                (frame.getMethodName() == null ? "?" : frame.getMethodName());
        recordNativeFrame(name, value, count);
    }

    private void recordNativeFrame(String frameName, double value, int count) {
        NativeStat stat = this.nativeStats.get(frameName);
        if (stat == null) {
            stat = new NativeStat(frameName);
            this.nativeStats.put(frameName, stat);
        }
        stat.value += value;
        stat.samples += count;
    }

    // ---------------------------------------------------------------------
    // Query / export
    // ---------------------------------------------------------------------

    synchronized List<SparkDeepProtos.Frame> exportFrames() {
        return this.frames.snapshot();
    }

    synchronized int frameCount() {
        return this.frames.size();
    }

    synchronized int[] frameIds(StackTraceElement[] stack) {
        return this.frames.ids(stack);
    }

    synchronized List<SparkDeepProtos.SampleBucket> exportSampleBuckets() {
        List<Long> offsets = new ArrayList<>(this.sampleBuckets.keySet());
        Collections.sort(offsets);
        List<SparkDeepProtos.SampleBucket> result = new ArrayList<>(offsets.size());
        for (Long offset : offsets) {
            BucketBuilder bucket = this.sampleBuckets.get(offset);
            SparkDeepProtos.SampleBucket.Builder builder = SparkDeepProtos.SampleBucket.newBuilder()
                    .setOffsetMs(offset)
                    .setTruncated(bucket.truncated);
            appendSamples(builder::addSamples, bucket.entries.values());
            result.add(builder.build());
        }
        return result;
    }

    synchronized List<SparkDeepProtos.SlowTick> exportSlowTicks() {
        drainPendingTicks();
        List<SparkDeepProtos.SlowTick> result = new ArrayList<>(this.slowTicks.size());
        for (SlowTickBuilder tick : this.slowTicks.values()) {
            SparkDeepProtos.SlowTick.Builder builder = SparkDeepProtos.SlowTick.newBuilder()
                    .setTick(tick.tick)
                    .setOffsetMs(tick.offsetMs)
                    .setDurationMs(tick.durationMs)
                    .setTruncated(tick.truncated)
                    .setTotalSamples(tick.totalSamples);
            appendSamples(builder::addSamples, tick.entries.values());
            result.add(builder.build());
        }
        return result;
    }

    synchronized List<SparkDeepProtos.ThreadStateStat> exportThreadStates() {
        List<StateStat> stats = new ArrayList<>(this.threadStates.values());
        Collections.sort(stats, (a, b) -> {
            int c = a.thread.compareTo(b.thread);
            if (c != 0) return c;
            c = a.state.compareTo(b.state);
            return c != 0 ? c : a.group.compareTo(b.group);
        });
        List<SparkDeepProtos.ThreadStateStat> result = new ArrayList<>(stats.size());
        for (StateStat stat : stats) {
            result.add(SparkDeepProtos.ThreadStateStat.newBuilder()
                    .setThread(stat.thread)
                    .setThreadGroup(stat.group)
                    .setState(stat.state)
                    .setValue(stat.value)
                    .setSamples(stat.samples)
                    .build());
        }
        return result;
    }

    synchronized List<SparkDeepProtos.AllocBucket> exportAllocBuckets() {
        List<SparkDeepProtos.AllocBucket> result = new ArrayList<>(this.allocBuckets.size());
        for (AllocBucketBuilder bucket : this.allocBuckets.values()) {
            SparkDeepProtos.AllocBucket.Builder builder = SparkDeepProtos.AllocBucket.newBuilder()
                    .setOffsetMs(bucket.offsetMs)
                    .setBytes(bucket.bytes)
                    .setCount(bucket.count);
            for (Map.Entry<String, Long> e : bucket.threadBytes.entrySet()) {
                builder.putThreadBytes(e.getKey(), e.getValue());
            }
            for (Map.Entry<String, Long> e : bucket.groupBytes.entrySet()) {
                builder.putGroupBytes(e.getKey(), e.getValue());
            }
            result.add(builder.build());
        }
        return result;
    }

    synchronized List<SparkDeepProtos.AllocClass> exportAllocClasses() {
        List<AllocClassStat> stats = new ArrayList<>(this.allocClasses.values());
        Collections.sort(stats, (a, b) -> {
            int c = Long.compare(b.bytes, a.bytes);
            return c != 0 ? c : a.className.compareTo(b.className);
        });
        List<SparkDeepProtos.AllocClass> result = new ArrayList<>(stats.size());
        for (AllocClassStat stat : stats) {
            result.add(SparkDeepProtos.AllocClass.newBuilder()
                    .setClassName(stat.className)
                    .setBytes(stat.bytes)
                    .setCount(stat.count)
                    .build());
        }
        return result;
    }

    synchronized List<SparkDeepProtos.LockClass> exportLockClasses() {
        List<LockClassStat> stats = new ArrayList<>(this.lockClasses.values());
        Collections.sort(stats, (a, b) -> {
            int c = Double.compare(b.durationNanos, a.durationNanos);
            return c != 0 ? c : a.className.compareTo(b.className);
        });
        List<SparkDeepProtos.LockClass> result = new ArrayList<>(stats.size());
        for (LockClassStat stat : stats) {
            result.add(SparkDeepProtos.LockClass.newBuilder()
                    .setClassName(stat.className)
                    .setDurationMs(stat.durationNanos / 1_000_000d)
                    .setCount(stat.count)
                    .build());
        }
        return result;
    }

    synchronized List<SparkDeepProtos.NativeFrame> exportNativeFrames(int limit) {
        List<NativeStat> stats = new ArrayList<>(this.nativeStats.values());
        Collections.sort(stats, (a, b) -> {
            int c = Double.compare(b.value, a.value);
            return c != 0 ? c : a.frame.compareTo(b.frame);
        });
        int size = Math.min(limit, stats.size());
        List<SparkDeepProtos.NativeFrame> result = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            NativeStat stat = stats.get(i);
            result.add(SparkDeepProtos.NativeFrame.newBuilder()
                    .setFrame(stat.frame)
                    .setSamples(stat.samples)
                    .setValue(stat.value)
                    .build());
        }
        return result;
    }

    synchronized long nativeSamples() {
        long total = 0;
        for (NativeStat stat : this.nativeStats.values()) {
            total += stat.samples;
        }
        return total;
    }

    synchronized double nativeValue() {
        double total = 0;
        for (NativeStat stat : this.nativeStats.values()) {
            total += stat.value;
        }
        return total;
    }

    synchronized long rawSamples() {
        return this.rawSamples;
    }

    synchronized long recordedSamples() {
        return this.recordedSamples;
    }

    synchronized long droppedSamples() {
        return this.droppedSamples;
    }

    synchronized long slowTickStacksDropped() {
        return this.slowTickStacksDropped;
    }

    synchronized long slowTicksDropped() {
        return this.slowTicksDropped + this.queueOverflows;
    }

    long queueOverflows() {
        return this.queueOverflows;
    }

    synchronized double queueMaxMs() {
        return this.maxQueueNanos / 1_000_000d;
    }

    synchronized long invalidSampleTimes() {
        return this.invalidSampleTimes;
    }

    private static void appendSamples(java.util.function.Consumer<SparkDeepProtos.SampleEntry> consumer,
                                      java.util.Collection<MutableSample> samples) {
        List<MutableSample> sorted = new ArrayList<>(samples);
        Collections.sort(sorted, (a, b) -> {
            int c = Double.compare(b.value, a.value);
            if (c != 0) return c;
            c = a.thread.compareTo(b.thread);
            if (c != 0) return c;
            return a.state.compareTo(b.state);
        });
        for (MutableSample sample : sorted) {
            SparkDeepProtos.SampleEntry.Builder builder = SparkDeepProtos.SampleEntry.newBuilder()
                    .setThread(sample.thread)
                    .setThreadGroup(sample.group)
                    .setState(sample.state)
                    .setValue(sample.value)
                    .setCount(sample.count);
            for (int frame : sample.frames) {
                builder.addFrames(frame);
            }
            consumer.accept(builder.build());
        }
    }

    private long toOffsetMs(long sampleTimeNanos) {
        long delta = sampleTimeNanos - this.startNanos;
        if (delta < 0) {
            delta = 0;
        }
        long elapsed = System.nanoTime() - this.startNanos;
        if (elapsed < 0) {
            elapsed = 0;
        }
        // A different clock origin would produce an absurd offset; keep the
        // samples ordered near the current parse point instead of dropping them.
        if (delta > elapsed + 300_000_000_000L) {
            this.invalidSampleTimes++;
            delta = elapsed;
        }
        return delta / 1_000_000L;
    }

    private static boolean isSleeping(ProfileSegment segment) {
        String state = segment.getThreadState();
        if ("STATE_SLEEPING".equals(state)) {
            return true;
        }
        AsyncStackTraceElement[] stack = segment.getStackTrace();
        for (int i = 0; i < Math.min(3, stack.length); i++) {
            String clazz = stack[i].getClassName();
            String method = stack[i].getMethodName();
            if (isSleeping(clazz, method)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isSleeping(ThreadInfo info) {
        Thread.State state = info.getThreadState();
        if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING) {
            return true;
        }
        StackTraceElement[] stack = info.getStackTrace();
        if (stack == null || stack.length == 0) {
            return false;
        }
        return isSleeping(stack[0].getClassName(), stack[0].getMethodName());
    }

    private static boolean isSleeping(String clazz, String method) {
        return (clazz.equals("java.lang.Thread") && method.equals("yield")) ||
                (clazz.equals("jdk.internal.misc.Unsafe") && method.equals("park")) ||
                (clazz.equals("sun.misc.Unsafe") && method.equals("park"));
    }

    private static boolean isNativeFrame(AsyncStackTraceElement frame) {
        return AsyncStackTraceElement.NATIVE_CALL.equals(frame.getClassName());
    }

    static String normalizeState(String raw) {
        if (raw == null || raw.isEmpty() || "<unknown>".equals(raw)) {
            return "UNKNOWN";
        }
        String state = raw;
        if (state.startsWith("STATE_")) {
            state = state.substring("STATE_".length());
        }
        return state.toUpperCase(Locale.ROOT);
    }

    private static String safe(String value) {
        return value == null ? "<unknown>" : value;
    }

    // ---------------------------------------------------------------------
    // Internal builders/keys
    // ---------------------------------------------------------------------

    private static final class BucketBuilder {
        final Map<SampleKey, MutableSample> entries = new LinkedHashMap<>();
        boolean truncated;
    }

    private static final class SlowTickBuilder {
        final int tick;
        final long offsetMs;
        final double durationMs;
        final Map<SampleKey, MutableSample> entries = new LinkedHashMap<>();
        boolean truncated;
        long totalSamples;

        SlowTickBuilder(int tick, long offsetMs, double durationMs) {
            this.tick = tick;
            this.offsetMs = offsetMs;
            this.durationMs = durationMs;
        }
    }

    private static final class SlowTickInterval {
        final int tick;
        final long startNanos;
        final long endNanos;
        final long offsetMs;
        final double durationMs;

        SlowTickInterval(int tick, long startNanos, long endNanos, long offsetMs, double durationMs) {
            this.tick = tick;
            this.startNanos = startNanos;
            this.endNanos = endNanos;
            this.offsetMs = offsetMs;
            this.durationMs = durationMs;
        }
    }

    private static final class MutableSample {
        final String thread;
        final String group;
        final String state;
        final int[] frames;
        double value;
        int count;

        MutableSample(String thread, String group, String state, int[] frames, double value, int count) {
            this.thread = thread;
            this.group = group;
            this.state = state;
            this.frames = frames;
            this.value = value;
            this.count = count;
        }
    }

    private static final class SampleKey {
        final String thread;
        final String state;
        final int[] frames;
        final int hash;

        SampleKey(String thread, String state, int[] frames) {
            this.thread = thread;
            this.state = state;
            this.frames = frames;
            this.hash = 31 * (31 * thread.hashCode() + state.hashCode()) + Arrays.hashCode(frames);
        }

        @Override
        public int hashCode() {
            return this.hash;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof SampleKey)) return false;
            SampleKey that = (SampleKey) o;
            return this.hash == that.hash &&
                    this.thread.equals(that.thread) &&
                    this.state.equals(that.state) &&
                    Arrays.equals(this.frames, that.frames);
        }
    }

    private static final class StateStat {
        final String thread;
        final String group;
        final String state;
        double value;
        int samples;

        StateStat(String thread, String group, String state) {
            this.thread = thread;
            this.group = group;
            this.state = state;
        }
    }

    private static final class AllocBucketBuilder {
        final long offsetMs;
        long bytes;
        long count;
        final Map<String, Long> threadBytes = new LinkedHashMap<>();
        final Map<String, Long> groupBytes = new LinkedHashMap<>();

        AllocBucketBuilder(long offsetMs) {
            this.offsetMs = offsetMs;
        }
    }

    private static final class AllocClassStat {
        final String className;
        long bytes;
        long count;

        AllocClassStat(String className) {
            this.className = className;
        }
    }

    private static final class LockClassStat {
        final String className;
        double durationNanos;
        long count;

        LockClassStat(String className) {
            this.className = className;
        }
    }

    private static final class NativeStat {
        final String frame;
        double value;
        long samples;

        NativeStat(String frame) {
            this.frame = frame;
        }
    }
}
