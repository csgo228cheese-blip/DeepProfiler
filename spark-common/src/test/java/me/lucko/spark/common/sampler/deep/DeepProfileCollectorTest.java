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

import me.lucko.spark.api.deep.SparkProfiler;
import me.lucko.spark.common.SparkPlatform;
import me.lucko.spark.common.sampler.SamplerMode;
import me.lucko.spark.common.sampler.ThreadDumper;
import me.lucko.spark.common.sampler.ThreadGrouper;
import me.lucko.spark.common.sampler.async.AsyncStackTraceElement;
import me.lucko.spark.common.sampler.async.ProfileSegment;
import me.lucko.spark.common.sampler.source.ClassSourceLookup;
import me.lucko.spark.common.util.classfinder.FallbackClassFinder;
import me.lucko.spark.proto.SparkDeepProtos;
import me.lucko.spark.proto.SparkSamplerProtos;
import me.lucko.spark.test.plugin.TestSparkPlugin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.nio.file.Path;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DeepProfileCollectorTest {

    private static DeepProfileCollector newCollector(SparkPlatform platform, DeepProfileConfig config,
                                                     SamplerMode mode, String event) {
        return new DeepProfileCollector(platform, config, mode, event, 4.0d, false, false, false, -1,
                ThreadDumper.ALL, ThreadGrouper.BY_POOL.get(), "java", null);
    }

    private static SparkDeepProtos.DeepProfileData export(DeepProfileCollector collector) {
        SparkSamplerProtos.SamplerData.Builder builder = SparkSamplerProtos.SamplerData.newBuilder();
        collector.writeToProto(builder, ClassSourceLookup.NO_OP, FallbackClassFinder.INSTANCE);
        return builder.build().getDeepProfile();
    }

    private static ProfileSegment segment(long time, String thread, String state, String leafClass, String leafMethod, String rootClass, String rootMethod, long value) {
        AsyncStackTraceElement[] stack = new AsyncStackTraceElement[]{
                new AsyncStackTraceElement(leafClass, leafMethod, "()V"),
                new AsyncStackTraceElement(rootClass, rootMethod, "()V")
        };
        return new ProfileSegment(1, thread, stack, value, state, time);
    }

    @Test
    public void worldFramesKeepCountsAndDeltasUntilExport() {
        java.util.Map<String, DeepProfileCollector.WorldCountsState> latest = new java.util.LinkedHashMap<>();
        DeepWorldSnapshot old = DeepWorldSnapshot.counts("world", "NORMAL", 4, 5, 6, 7);
        DeepWorldSnapshot next = DeepWorldSnapshot.counts("world", "NORMAL", 40, 50, 60, 70);
        DeepProfileCollector.WorldFrame first = new DeepProfileCollector.WorldFrame(11,
                Collections.singletonList(old), latest, Collections.emptyMap());
        DeepProfileCollector.WorldFrame delta = new DeepProfileCollector.WorldFrame(22, null, latest,
                Collections.singletonMap("world", new long[]{1, 2, 3, 4}));
        DeepProfileCollector.WorldFrame last = new DeepProfileCollector.WorldFrame(33,
                Collections.singletonList(next), latest, Collections.singletonMap("other", new long[]{5, 6, 7, 8}));
        assertEquals(11, first.toProto().getOffsetMs());
        assertEquals(0, first.toProto().getWorldsOrThrow("world").getChunksLoaded());
        SparkDeepProtos.WorldCounts counts = delta.toProto().getWorldsOrThrow("world");
        assertEquals(4, counts.getPlayers());
        assertEquals(5, counts.getEntities());
        assertEquals(6, counts.getTileEntities());
        assertEquals(7, counts.getChunks());
        assertEquals(1, counts.getChunksLoaded());
        assertEquals(2, counts.getChunksUnloaded());
        assertEquals(3, counts.getEntitiesSpawned());
        assertEquals(4, counts.getEntitiesRemoved());
        assertEquals(40, last.toProto().getWorldsOrThrow("world").getPlayers());
        assertEquals(8, last.toProto().getWorldsOrThrow("other").getEntitiesRemoved());
        assertEquals(last.toProto(), last.toProto());
    }

    @Test
    public void testExecutionTimelineAndSlowTick(@TempDir Path dir) throws Exception {
        try (TestSparkPlugin plugin = new TestSparkPlugin(dir)) {
            SparkPlatform platform = plugin.platform();
            DeepProfileConfig config = DeepProfileConfig.defaults()
                    .slowTickThresholdMs(50)
                    .spikeThresholdMs(100)
                    .spikePreRollTicks(10)
                    .spikeBurstEnabled(false);
            DeepProfileCollector collector = newCollector(platform, config, SamplerMode.EXECUTION, "wall");
            collector.start();

            collector.onTickStart(1);
            collector.onTickEnd(1.0d);
            collector.onTickStart(2);
            collector.onTickEnd(0.5d);
            collector.onTickStart(3);
            long sampleTime = System.nanoTime();
            collector.onTickEnd(120.0d);
            collector.recordAsyncSample(
                    segment(sampleTime, "Server thread", "STATE_RUNNABLE", "com.example.Leaf", "run", "com.example.Root", "tick", 1000),
                    1000, null, true);
            SparkProfiler.addMarker("unit-marker");
            collector.recordAutoTrigger("unit", 5, Collections.singletonMap("why", "test"));
            collector.stop(false);

            SparkDeepProtos.DeepProfileData deep = export(collector);
            assertEquals("spark-deep", deep.getFormat());
            assertEquals(1, deep.getFormatVersion());
            assertEquals("execution", deep.getMetadata().getMode());
            assertEquals("us", deep.getMetadata().getSampleValueUnit());
            assertEquals("auto", deep.getMetadata().getLaunchReason());
            assertEquals("unit", deep.getAutoCapture().getTriggerReason());
            assertTrue(deep.getAutoCapture().getAutoTriggered());
            assertEquals(1, deep.getTriggersCount());

            assertEquals(3, deep.getTicksCount());
            SparkDeepProtos.TickSummary summary = deep.getTickSummary();
            assertEquals(3, summary.getCount());
            assertEquals(1, summary.getSlowCount());
            assertEquals(120.0d, summary.getMaxMs(), 0.001d);
            assertEquals(1, summary.getOver100Ms());

            assertEquals(1, deep.getSlowTicksCount());
            SparkDeepProtos.SlowTick slow = deep.getSlowTicks(0);
            assertEquals(1, slow.getTotalSamples());
            assertEquals(1, slow.getSamplesCount());
            SparkDeepProtos.SampleEntry slowSample = slow.getSamples(0);
            assertEquals(1000.0d, slowSample.getValue(), 0.001d);
            assertEquals("RUNNABLE", slowSample.getState());
            // frames are stored root -> leaf
            assertEquals("com.example.Root", deep.getFrames(slowSample.getFrames(0)).getClassName());
            assertEquals("com.example.Leaf", deep.getFrames(slowSample.getFrames(1)).getClassName());

            assertEquals(1, deep.getSampleBucketsCount());
            SparkDeepProtos.SampleEntry bucketSample = deep.getSampleBuckets(0).getSamples(0);
            assertEquals("Server thread", bucketSample.getThread());
            assertEquals("Server thread", bucketSample.getThreadGroup());

            assertEquals(1, deep.getThreadStatesCount());
            SparkDeepProtos.ThreadStateStat state = deep.getThreadStates(0);
            assertEquals("RUNNABLE", state.getState());
            assertEquals(1000.0d, state.getValue(), 0.001d);

            // one tick-threshold spike + one auto-trigger snapshot
            assertEquals(2, deep.getSpikesCount());
            SparkDeepProtos.SpikeCapture tickSpike = deep.getSpikes(0);
            assertEquals("tick_mspt", tickSpike.getTrigger());
            assertEquals(120.0d, tickSpike.getDurationMs(), 0.001d);
            assertEquals(3, tickSpike.getPreRollCount());
            assertFalse(tickSpike.hasBurst());
            assertTrue(deep.getTimelineList().stream().anyMatch(e -> e.getType().equals("slow_tick")));
            assertTrue(deep.getTimelineList().stream().anyMatch(e -> e.getType().equals("spike")));
            assertTrue(deep.getTimelineList().stream().anyMatch(e -> e.getType().equals("trigger")));
            assertTrue(deep.getTimelineList().stream().anyMatch(e -> e.getType().equals("marker")));
            assertEquals(1, deep.getMarkersCount());
            assertEquals("unit-marker", deep.getMarkers(0).getLabel());
            assertEquals(deep.getTicksCount(), deep.getOverhead().getTickHookCount());
            assertTrue(deep.getOverhead().getTickHookP99UpperMs() > 0.0d);
            assertEquals(1, deep.getOverhead().getRawSamples());
            assertEquals(1, deep.getOverhead().getSamplesRecorded());
        }
    }

    @Test
    public void testJavaDumpSlowTickBackfill(@TempDir Path dir) throws Exception {
        try (TestSparkPlugin plugin = new TestSparkPlugin(dir)) {
            DeepProfileConfig config = DeepProfileConfig.defaults()
                    .slowTickThresholdMs(50)
                    .spikeThresholdMs(500)
                    .spikeBurstEnabled(false);
            DeepProfileCollector collector = newCollector(plugin.platform(), config, SamplerMode.EXECUTION, "wall");
            collector.start();

            collector.onTickStart(1);
            long sampleTime = System.nanoTime();
            ThreadInfo info = ManagementFactory.getThreadMXBean()
                    .getThreadInfo(Thread.currentThread().getId(), 32);
            collector.recordJavaDump(new ThreadInfo[]{info}, sampleTime, 4000);
            collector.onTickEnd(120.0d);
            collector.stop(false);

            SparkDeepProtos.DeepProfileData deep = export(collector);
            assertEquals(1, deep.getSlowTicksCount());
            SparkDeepProtos.SlowTick slow = deep.getSlowTicks(0);
            assertTrue(slow.getTotalSamples() >= 1);
            assertEquals(1, slow.getSamplesCount());
            SparkDeepProtos.SampleEntry sample = slow.getSamples(0);
            assertEquals(4000.0d, sample.getValue(), 0.001d);
            boolean foundTestFrame = false;
            for (int frameId : sample.getFramesList()) {
                if (deep.getFrames(frameId).getClassName().contains("DeepProfileCollectorTest")) {
                    foundTestFrame = true;
                }
            }
            assertTrue(foundTestFrame);
        }
    }

    @Test
    public void testCpuEventSamplesAreActive(@TempDir Path dir) throws Exception {
        try (TestSparkPlugin plugin = new TestSparkPlugin(dir)) {
            DeepProfileConfig config = DeepProfileConfig.defaults()
                    .spikeThresholdMs(500)
                    .spikeBurstEnabled(false);
            DeepProfileCollector collector = newCollector(plugin.platform(), config, SamplerMode.EXECUTION, "cpu");
            collector.start();
            long now = System.nanoTime();
            collector.recordAsyncSample(
                    segment(now, "Server thread", "DEFAULT", "com.example.Leaf", "run", "com.example.Root", "tick", 1000),
                    1000, null, true);
            collector.stop(false);

            SparkDeepProtos.DeepProfileData deep = export(collector);
            assertEquals("cpu", deep.getMetadata().getEvent());
            assertEquals(1, deep.getThreadStatesCount());
            SparkDeepProtos.ThreadStateStat state = deep.getThreadStates(0);
            assertEquals("CPU", state.getState());
            assertEquals(1000.0d, state.getValue(), 0.001d);
        }
    }

    @Test
    public void testAllocationCapture(@TempDir Path dir) throws Exception {
        try (TestSparkPlugin plugin = new TestSparkPlugin(dir)) {
            SparkPlatform platform = plugin.platform();
            DeepProfileCollector collector = newCollector(platform, DeepProfileConfig.defaults(), SamplerMode.ALLOCATION, "alloc");
            collector.start();
            long now = System.nanoTime();
            collector.recordAsyncSample(segment(now, "Server thread", "STATE_RUNNABLE", "com.example.Leaf", "run", "com.example.Root", "tick", 1024), 1024, "java.lang.Long", false);
            collector.recordAsyncSample(segment(now, "Server thread", "STATE_RUNNABLE", "com.example.Leaf", "run", "com.example.Root", "tick", 4096), 4096, "com.example.Obj", false);
            collector.stop(false);

            SparkDeepProtos.DeepProfileData deep = export(collector);
            assertEquals("bytes", deep.getMetadata().getSampleValueUnit());
            assertEquals("allocation", deep.getMetadata().getMode());
            assertEquals("alloc", deep.getMetadata().getEvent());
            assertEquals(2, deep.getAllocClassesCount());
            assertEquals("com.example.Obj", deep.getAllocClasses(0).getClassName());
            assertEquals(4096, deep.getAllocClasses(0).getBytes());
            assertEquals(1, deep.getAllocBucketsCount());
            assertEquals(5120, deep.getAllocBuckets(0).getBytes());
            assertEquals(2, deep.getAllocBuckets(0).getCount());
            assertEquals(5120, deep.getAllocBuckets(0).getThreadBytesOrThrow("Server thread"));
            assertEquals(0, deep.getPluginStatsCount());
        }
    }

    @Test
    public void testLockCapture(@TempDir Path dir) throws Exception {
        try (TestSparkPlugin plugin = new TestSparkPlugin(dir)) {
            SparkPlatform platform = plugin.platform();
            DeepProfileCollector collector = newCollector(platform, DeepProfileConfig.defaults(), SamplerMode.LOCK, "lock");
            collector.start();
            collector.recordAsyncSample(segment(System.nanoTime(), "Server thread", "UNKNOWN", "com.example.Leaf", "run", "com.example.Root", "tick", 5_000_000L), 5_000_000L, "java.lang.Object", false);
            collector.stop(false);

            SparkDeepProtos.DeepProfileData deep = export(collector);
            assertEquals("ns", deep.getMetadata().getSampleValueUnit());
            assertEquals("lock", deep.getMetadata().getMode());
            assertEquals("lock", deep.getMetadata().getEvent());
            assertEquals(1, deep.getLockClassesCount());
            assertEquals("java.lang.Object", deep.getLockClasses(0).getClassName());
            assertEquals(5.0d, deep.getLockClasses(0).getDurationMs(), 0.001d);
        }
    }

    @Test
    public void completedBurstsStopRequestingThreadDumps(@TempDir Path dir) throws Exception {
        try (TestSparkPlugin plugin = new TestSparkPlugin(dir)) {
            java.util.concurrent.atomic.AtomicInteger calls = new java.util.concurrent.atomic.AtomicInteger();
            ThreadDumper counting = new ThreadDumper() {
                @Override public ThreadInfo[] dumpThreads(java.lang.management.ThreadMXBean bean) {
                    calls.incrementAndGet();
                    return new ThreadInfo[0];
                }
                @Override public boolean isThreadIncluded(long id, String name) {
                    return true;
                }
                @Override public SparkSamplerProtos.SamplerMetadata.ThreadDumper getMetadata() {
                    return ThreadDumper.ALL.getMetadata();
                }
            };
            DeepProfileConfig config = DeepProfileConfig.defaults().spikeThresholdMs(100)
                    .spikeBurstEnabled(true).spikeBurstDurationMs(120).spikeBurstIntervalMs(5);
            DeepProfileCollector collector = new DeepProfileCollector(plugin.platform(), config,
                    SamplerMode.EXECUTION, "wall", 4.0d, false, false, false, -1,
                    counting, ThreadGrouper.BY_POOL.get(), "java", null);
            collector.start();
            try {
                for (int tick = 1; tick <= 3; tick++) {
                    int before = calls.get();
                    collector.onTickStart(tick);
                    collector.onTickEnd(155.0d);
                    Thread.sleep(250L);
                    int after = calls.get();
                    assertTrue(after > before);
                    // The collector is still running. Counting stored samples alone
                    // would miss an expired task that still requests JVM dumps.
                    Thread.sleep(100L);
                    assertEquals(after, calls.get());
                }
            } finally {
                collector.stop(false);
            }
        }
    }

    @Test
    public void testSpikeBurst(@TempDir Path dir) throws Exception {
        try (TestSparkPlugin plugin = new TestSparkPlugin(dir)) {
            SparkPlatform platform = plugin.platform();
            DeepProfileConfig config = DeepProfileConfig.defaults()
                    .spikeThresholdMs(100)
                    .spikeBurstEnabled(true)
                    .spikeBurstDurationMs(100)
                    .spikeBurstIntervalMs(5);
            DeepProfileCollector collector = newCollector(platform, config, SamplerMode.EXECUTION, "wall");
            collector.start();
            collector.onTickStart(1);
            collector.onTickEnd(150.0d);
            Thread.sleep(250L);
            collector.stop(false);

            SparkDeepProtos.DeepProfileData deep = export(collector);
            assertEquals(1, deep.getSpikesCount());
            SparkDeepProtos.SpikeCapture spike = deep.getSpikes(0);
            assertTrue(spike.hasBurst());
            assertTrue(spike.getBurst().getSampleCount() > 0);
            assertTrue(deep.getOverhead().getSpikeBurstsStarted() >= 1);
            assertTrue(deep.getOverhead().getSpikeBurstSamples() > 0);
        }
    }

    @Test
    public void testMarkerWithoutActiveCollectorIsNoOp(@TempDir Path dir) throws Exception {
        try (TestSparkPlugin plugin = new TestSparkPlugin(dir)) {
            SparkProfiler.addMarker("nobody-listening");
            assertNotNull(plugin.platform());
        }
    }

    @Test
    public void testRuntimeRedaction() {
        assertEquals("-Ddb.password=***", DeepMetadataHelper.redact("-Ddb.password=secret"));
        assertEquals("-Xmx4G", DeepMetadataHelper.redact("-Xmx4G"));
    }

    @Test
    void slowTickProducerDoesNotWaitForParser() throws Exception {
        DeepSampleAccumulator samples = new DeepSampleAccumulator(
                DeepProfileConfig.defaults().maxSlowTicks(4096), SamplerMode.EXECUTION,
                ThreadGrouper.BY_POOL.get(), false, System.nanoTime(), false);
        synchronized (samples) {
            java.util.concurrent.CompletableFuture.runAsync(() -> {
                for (int i = 0; i <= DeepSampleAccumulator.QUEUE_CAPACITY; i++) {
                    samples.registerSlowTick(i, i, i + 1, i, 60);
                }
            }).get(5, java.util.concurrent.TimeUnit.SECONDS);
        }
        assertEquals(1, samples.queueOverflows());
        assertEquals(DeepSampleAccumulator.QUEUE_CAPACITY, samples.exportSlowTicks().size());
        samples.registerSlowTick(9999, 9999, 10000, 9999, 60);
        assertEquals(DeepSampleAccumulator.QUEUE_CAPACITY + 1, samples.exportSlowTicks().size());
        assertEquals(1, samples.slowTicksDropped());
    }
}
