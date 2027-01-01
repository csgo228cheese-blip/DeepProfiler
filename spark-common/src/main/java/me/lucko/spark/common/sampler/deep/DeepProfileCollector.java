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

import com.sun.management.GarbageCollectionNotificationInfo;
import me.lucko.spark.api.deep.SparkProfiler;
import me.lucko.spark.common.SparkPlatform;
import me.lucko.spark.common.monitor.memory.GarbageCollectionMonitor;
import me.lucko.spark.common.platform.PlatformInfo;
import me.lucko.spark.common.sampler.SamplerMode;
import me.lucko.spark.common.sampler.ThreadDumper;
import me.lucko.spark.common.sampler.ThreadGrouper;
import me.lucko.spark.common.sampler.async.ProfileSegment;
import me.lucko.spark.common.sampler.source.ClassSourceLookup;
import me.lucko.spark.common.sampler.window.ProfilingWindowUtils;
import me.lucko.spark.common.tick.TickHook;
import me.lucko.spark.common.tick.TickReporter;
import me.lucko.spark.common.util.TimeUtil;
import me.lucko.spark.common.util.classfinder.ClassFinder;
import me.lucko.spark.proto.SparkDeepProtos;
import me.lucko.spark.proto.SparkDeepProtos.DeepProfileData;
import me.lucko.spark.proto.SparkSamplerProtos;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;

/**
 * Collects the deep-profiling extension data for one sampler.
 *
 * <p>The collector combines:
 * <ul>
 *   <li>a tick timeline with histogram + slow-tick samples + spike snapshots;</li>
 *   <li>GC events from GC MXBean notifications;</li>
 *   <li>chunk/entity/player/world-save events and periodic world counts;</li>
 *   <li>fine-grained sample buckets, allocation buckets/classes, lock classes,
 *       thread states and native leaves (from the active profiler engine);</li>
 *   <li>JFR safepoint/JIT compilation events when the platform provides them;</li>
 *   <li>markers from the {@link SparkProfiler} API.</li>
 * </ul>
 */
public final class DeepProfileCollector {

    private static final String FORMAT = "spark-deep";
    private static final int FORMAT_VERSION = 1;
    private static final int MAX_TIMELINE_EVENTS = 200_000;
    private static final int MAX_RECENT_EVENTS = 256;
    private static final int MAX_MARKERS = 10_000;
    private static final int CHUNK_UNLOAD_BATCH_THRESHOLD = 16;
    private static final int CHUNK_UNLOAD_BATCH_DEFAULT = 16;

    private static final AtomicReference<DeepProfileCollector> ACTIVE = new AtomicReference<>();
    private static final AtomicReference<SparkProfiler.MarkerSink> SINK = new AtomicReference<>();

    private final SparkPlatform platform;
    private final DeepProfileConfig config;
    private final SamplerMode mode;
    private final String eventId;
    private final double samplingInterval;
    private final boolean background;
    private final boolean ignoreSleeping;
    private final boolean allocLiveOnly;
    private final int onlyTicksOver;
    private final ThreadDumper threadDumper;
    private final ThreadDumper spikeBurstThreadDumper;
    private final ThreadGrouper threadGrouper;
    private final String engineName;
    private final String engineVersion;
    private final DeepPlatformBridge bridge;
    private final DeepSampleAccumulator samples;

    private final long startNanos;
    private final long startWallTimeMs;
    private long stopWallTimeMs = -1;

    private boolean started;
    private boolean stopped;
    private boolean cancelled;

    private final List<TickRecord> ticks = new ArrayList<>();
    private final ArrayDeque<TickRecord> tickRing = new ArrayDeque<>();
    private final List<SparkDeepProtos.GcEvent> gcEvents = new ArrayList<>();
    private final List<SparkDeepProtos.TimelineEvent> timeline = new ArrayList<>();
    private final ArrayDeque<SparkDeepProtos.TimelineEvent> recentEvents = new ArrayDeque<>();
    private final List<SparkDeepProtos.Marker> markers = new ArrayList<>();
    private final List<WorldFrame> worldSamples = new ArrayList<>();
    private final List<SpikeCaptureBuilder> spikes = new ArrayList<>();
    private final List<SparkDeepProtos.TriggerRecord> triggers = new ArrayList<>();

    private Map<String, long[]> worldDeltas = new LinkedHashMap<>();
    private final Map<String, WorldCountsState> latestWorldCounts = new LinkedHashMap<>();
    private List<DeepWorldSnapshot> initialWorld = Collections.emptyList();
    private List<DeepWorldSnapshot> latestWorldSnapshots = Collections.emptyList();
    private Map<String, String> cachedServerSettings;
    private Map<String, String> fileSettings = Collections.emptyMap();
    private Map<String, String> cachedConfigHashes = Collections.emptyMap();
    private String cachedConfigHash;

    private int currentTick = -1;
    private long tickStartNanos = -1;
    private long startHookCost;
    private long hookCount;
    private long hookGe1ms;
    private long hookPairMax;
    private final long[] hookMicros = new long[10001];
    private long snapshotCount;
    private long snapshotTotal;
    private long snapshotMax;

    private List<DeepWorldSnapshot> timedSnapshot(boolean detailed) {
        long start = System.nanoTime();
        try {
            return this.bridge.snapshotWorlds(detailed);
        } finally {
            long elapsed = System.nanoTime() - start;
            this.snapshotCount++;
            this.snapshotTotal += elapsed;
            this.snapshotMax = Math.max(this.snapshotMax, elapsed);
        }
    }

    private double hookP99UpperMs() {
        long rank = this.hookCount - this.hookCount / 100;
        for (int i = 0; i < this.hookMicros.length; i++) {
            rank -= this.hookMicros[i];
            if (rank <= 0) {
                return i / 1000.0d;
            }
        }
        return this.hookPairMax / 1_000_000.0d;
    }
    private int completedTicks;
    private long pendingChunkUnloads;
    private final Map<String, Long> pendingChunkUnloadsByWorld = new LinkedHashMap<>();

    private GarbageCollectionMonitor gcMonitor;
    private DeepPlatformBridge.JvmEventRecorder jvmRecorder;
    private DeepJvmEvents jvmEvents = DeepJvmEvents.EMPTY;
    private Set<String> heapPoolNames = Collections.emptySet();

    // spike burst
    private ScheduledExecutorService burstExecutor;
    private final Set<ScheduledFuture<?>> burstFutures = new HashSet<>();
    private SpikeBurstBuilder activeBurst;

    // auto capture
    private boolean autoTriggered;
    private String autoReason = "";
    private long autoOffsetMs;
    private int autoPostSeconds;
    private final Map<String, String> autoDetails = new LinkedHashMap<>();

    // overhead counters
    private final AtomicLong hookTotalNanos = new AtomicLong();
    private final AtomicLong hookWaitMaxNanos = new AtomicLong();
    private final AtomicLong hookMaxNanos = new AtomicLong();
    private final AtomicLong worldHookTotalNanos = new AtomicLong();
    private final AtomicLong gcHookTotalNanos = new AtomicLong();
    private final AtomicLong eventsRecorded = new AtomicLong();
    private final AtomicLong eventsDropped = new AtomicLong();
    private final AtomicLong spikeBurstsStarted = new AtomicLong();
    private final AtomicLong spikeBurstsSkipped = new AtomicLong();
    private final AtomicLong spikeBurstSamples = new AtomicLong();
    private final AtomicLong jvmEventsRecorded = new AtomicLong();
    private long parseTotalNanos;

    public DeepProfileCollector(SparkPlatform platform,
                                DeepProfileConfig config,
                                SamplerMode mode,
                                String eventId,
                                double samplingInterval,
                                boolean background,
                                boolean ignoreSleeping,
                                boolean allocLiveOnly,
                                int onlyTicksOver,
                                ThreadDumper threadDumper,
                                ThreadGrouper threadGrouper,
                                String engineName,
                                String engineVersion) {
        this.platform = platform;
        this.config = config;
        this.mode = mode;
        this.eventId = eventId;
        this.samplingInterval = samplingInterval;
        this.background = background;
        this.ignoreSleeping = ignoreSleeping;
        this.allocLiveOnly = allocLiveOnly;
        this.onlyTicksOver = onlyTicksOver;
        this.threadDumper = threadDumper;
        ThreadDumper burstDumper = threadDumper;
        if (burstDumper == null || burstDumper == ThreadDumper.ALL) {
            ThreadDumper defaultDumper = platform.getPlugin().getDefaultThreadDumper();
            if (defaultDumper != null && defaultDumper != ThreadDumper.ALL) {
                burstDumper = defaultDumper;
            }
        }
        this.spikeBurstThreadDumper = burstDumper == null ? ThreadDumper.ALL : burstDumper;
        this.threadGrouper = threadGrouper;
        this.engineName = engineName;
        this.engineVersion = engineVersion;
        this.bridge = platform.getPlugin().createDeepPlatformBridge();
        this.startNanos = System.nanoTime();
        this.startWallTimeMs = System.currentTimeMillis();
        boolean cpuEvent = "cpu".equalsIgnoreCase(eventId) || "ctimer".equalsIgnoreCase(eventId);
        this.samples = new DeepSampleAccumulator(config, mode, threadGrouper, ignoreSleeping, this.startNanos, cpuEvent);
    }

    // ---------------------------------------------------------------------
    // Lifecycle
    // ---------------------------------------------------------------------

    public synchronized void start() {
        if (this.started) {
            throw new IllegalStateException("collector already started");
        }
        this.started = true;

        if (!this.config.enabled()) {
            return;
        }

        try {
            this.cachedConfigHashes = Collections.unmodifiableMap(new LinkedHashMap<>(this.bridge.collectConfigHashes()));
            this.cachedConfigHash = this.bridge.collectCombinedConfigHash(this.cachedConfigHashes);
            this.fileSettings = this.bridge.collectFileSettings(this.cachedConfigHashes);
        } catch (Throwable t) {
            this.platform.getPlugin().log(Level.WARNING, "Failed to prepare deep config metadata", t);
        }

        if (!this.background || this.config.jvmEvents()) {
            startJvmRecorderLocked();
        }

        this.heapPoolNames = new HashSet<>();
        for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
            if (pool.getType() == MemoryType.HEAP) {
                this.heapPoolNames.add(pool.getName());
            }
        }

        try {
            this.gcMonitor = new GarbageCollectionMonitor();
            this.gcMonitor.addListener(this::onGarbageCollection);
        } catch (Throwable t) {
            this.platform.getPlugin().log(Level.WARNING, "Failed to attach deep GC monitor", t);
            this.gcMonitor = null;
        }

        if (this.config.worldTracking()) {
            try {
                this.bridge.startWorldTracking(this.worldListener);
            } catch (Throwable t) {
                this.platform.getPlugin().log(Level.WARNING, "Failed to start deep world tracking", t);
            }
        }

        if (this.config.markerSink()) {
            SparkProfiler.MarkerSink sink = SINK.get();
            if (sink == null) {
                sink = (category, label) -> {
                    DeepProfileCollector active = ACTIVE.get();
                    if (active != null) {
                        active.recordMarker(category, label);
                    }
                };
                if (SINK.compareAndSet(null, sink)) {
                    SparkProfiler.install(sink);
                } else {
                    sink = SINK.get();
                }
            }
            SparkProfiler.install(sink);
            ACTIVE.set(this);
        }

        TickHook tickHook = this.platform.getTickHook();
        if (tickHook != null) {
            tickHook.addCallback(this.tickHookCallback);
        }
        TickReporter tickReporter = this.platform.getTickReporter();
        if (tickReporter != null) {
            tickReporter.addCallback(this.tickReporterCallback);
        }
    }

    private void startJvmRecorderLocked() {
        if (this.jvmRecorder != null || this.stopped) {
            return;
        }
        try {
            this.jvmRecorder = this.bridge.createJvmEventRecorder();
            if (this.jvmRecorder != null) {
                this.jvmRecorder.start();
            }
        } catch (Throwable t) {
            this.platform.getPlugin().log(Level.WARNING, "Failed to start JVM event recorder", t);
            this.jvmRecorder = null;
        }
    }

    public void stop(boolean cancelled) {
        DeepPlatformBridge.JvmEventRecorder recorder;
        synchronized (this) {
            if (this.stopped) {
                return;
            }
            detach(cancelled);
            recorder = this.jvmRecorder;
            this.jvmRecorder = null;
        }
        // In-flight tick and world callbacks must not wait for a JFR dump.
        if (recorder != null) {
            try {
                if (cancelled) {
                    recorder.cancel();
                } else {
                    DeepJvmEvents events = recorder.stopAndCollect();
                    synchronized (this) {
                        this.jvmEvents = events;
                        this.jvmEventsRecorded.set(events.safepoints().size() + events.compilations().size());
                    }
                }
            } catch (Throwable t) {
                this.platform.getPlugin().log(Level.WARNING, "Failed to collect JVM events", t);
            }
        }
    }

    private void detach(boolean cancelled) {
        this.stopped = true;
        this.cancelled = cancelled;
        this.stopWallTimeMs = System.currentTimeMillis();

        ACTIVE.compareAndSet(this, null);

        TickHook tickHook = this.platform.getTickHook();
        if (tickHook != null) {
            tickHook.removeCallback(this.tickHookCallback);
        }
        TickReporter tickReporter = this.platform.getTickReporter();
        if (tickReporter != null) {
            tickReporter.removeCallback(this.tickReporterCallback);
        }

        if (this.gcMonitor != null) {
            this.gcMonitor.close();
            this.gcMonitor = null;
        }
        if (this.config.worldTracking()) {
            try {
                this.bridge.stopWorldTracking();
            } catch (Throwable t) {
                this.platform.getPlugin().log(Level.WARNING, "Failed to stop deep world tracking", t);
            }
        }

        SpikeBurstBuilder active = this.activeBurst;
        if (active != null) {
            finishBurst(active, false);
        }
        for (ScheduledFuture<?> future : this.burstFutures) {
            future.cancel(false);
        }
        this.burstFutures.clear();
        if (this.burstExecutor != null) {
            this.burstExecutor.shutdownNow();
            this.burstExecutor = null;
        }
    }

    public synchronized boolean isStarted() {
        return this.started;
    }

    public synchronized boolean isStopped() {
        return this.stopped;
    }

    public DeepProfileConfig getConfig() {
        return this.config;
    }

    public long getStartWallTimeMs() {
        return this.startWallTimeMs;
    }

    public synchronized void addParseDurationMs(double millis) {
        if (millis > 0) {
            this.parseTotalNanos += (long) (millis * 1_000_000d);
        }
    }

    public synchronized int getSpikeCount() {
        return this.spikes.size();
    }

    public synchronized int getTickCount() {
        return this.completedTicks;
    }

    public synchronized int getGcEventCount() {
        return this.gcEvents.size();
    }

    public synchronized int getSlowTickCount() {
        int count = 0;
        for (TickRecord tick : this.ticks) {
            if (tick.slow) {
                count++;
            }
        }
        return count;
    }

    public synchronized int getMarkerCount() {
        return this.markers.size();
    }

    // ---------------------------------------------------------------------
    // Public hooks used by sampler integrations
    // ---------------------------------------------------------------------

    public void recordAsyncSample(ProfileSegment segment, long value, String allocatedClassName, boolean executionEvent) {
        this.samples.recordAsyncSample(segment, value, allocatedClassName, executionEvent);
    }

    public void recordJavaDump(ThreadInfo[] threadDumps, long sampleTimeNanos, long valueUs) {
        this.samples.recordJavaDump(threadDumps, sampleTimeNanos, valueUs);
    }

    public void pruneBefore(long cutoffOffsetMs) {
        synchronized (this) {
            this.ticks.removeIf(tick -> tick.offsetMs < cutoffOffsetMs);
            this.timeline.removeIf(event -> event.getOffsetMs() < cutoffOffsetMs);
            this.markers.removeIf(marker -> marker.getOffsetMs() < cutoffOffsetMs);
            this.gcEvents.removeIf(event -> event.getStartOffsetMs() < cutoffOffsetMs);
            this.worldSamples.removeIf(sample -> sample.offsetMs < cutoffOffsetMs);
            this.spikes.removeIf(spike -> spike.offsetMs < cutoffOffsetMs);
            this.triggers.removeIf(trigger -> trigger.getOffsetMs() < cutoffOffsetMs);
            Iterator<SparkDeepProtos.TimelineEvent> it = this.recentEvents.iterator();
            while (it.hasNext()) {
                if (it.next().getOffsetMs() < cutoffOffsetMs) {
                    it.remove();
                }
            }
        }
        this.samples.pruneBefore(cutoffOffsetMs);
    }

    public synchronized void recordMarker(String category, String label) {
        if (!this.config.enabled()) {
            return;
        }
        if (this.stopped) {
            return;
        }
        if (this.markers.size() >= MAX_MARKERS) {
            this.eventsDropped.incrementAndGet();
            return;
        }
        String safeCategory = category == null || category.isEmpty() ? "custom" : trim(category, 64);
        String safeLabel = label == null ? "" : trim(label, 512);
        long offset = offsetNowMs();
        SparkDeepProtos.Marker marker = SparkDeepProtos.Marker.newBuilder()
                .setOffsetMs(offset)
                .setCategory(safeCategory)
                .setLabel(safeLabel)
                .build();
        this.markers.add(marker);
        Map<String, String> data = new HashMap<>();
        data.put("category", safeCategory);
        addTimelineEventLocked(offset, 0, "marker", safeLabel, data);
        addHookOverhead(0);
    }

    public synchronized void recordAutoTrigger(String reason, int postSeconds, Map<String, String> details) {
        if (!this.config.enabled() || this.stopped) {
            return;
        }
        long offset = offsetNowMs();
        String safeReason = reason == null ? "unknown" : reason;
        this.autoTriggered = true;
        this.autoReason = safeReason;
        this.autoOffsetMs = offset;
        this.autoPostSeconds = Math.max(0, postSeconds);
        this.autoDetails.clear();
        if (details != null) {
            this.autoDetails.putAll(details);
        }

        SparkDeepProtos.TriggerRecord.Builder trigger = SparkDeepProtos.TriggerRecord.newBuilder()
                .setOffsetMs(offset)
                .setReason(safeReason);
        if (details != null) {
            trigger.putAllDetails(details);
        }
        this.triggers.add(trigger.build());

        Map<String, String> eventData = new LinkedHashMap<>();
        if (details != null) {
            eventData.putAll(details);
        }
        eventData.put("post_seconds", Integer.toString(this.autoPostSeconds));
        addTimelineEventLocked(offset, 0, "trigger", safeReason, eventData);

        SpikeCaptureBuilder capture = snapshotSpike(offset, this.currentTick, 0.0d, "auto:" + safeReason, true);
        if (capture != null && this.spikes.size() < this.config.maxSpikeCaptures()) {
            this.spikes.add(capture);
        }
    }

    // ---------------------------------------------------------------------
    // Tick / world / GC callbacks
    // ---------------------------------------------------------------------

    private final TickHook.Callback tickHookCallback = new TickHook.Callback() {
        @Override
        public void onTick(int tick) {
            onTickStart(tick);
        }
    };

    private final TickReporter.Callback tickReporterCallback = new TickReporter.Callback() {
        @Override
        public void onTick(double duration) {
            onTickEnd(duration);
        }
    };

    void onTickStart(int tick) {
        long before = System.nanoTime();
        synchronized (this) {
            this.hookWaitMaxNanos.accumulateAndGet(System.nanoTime() - before, Math::max);
            onTickStartLocked(tick, before);
        }
    }

    private void onTickStartLocked(int tick, long t0) {
        if (!this.config.enabled() || this.stopped) {
            return;
        }
        this.currentTick = tick;
        this.tickStartNanos = t0;

        if (this.config.worldTracking() && this.initialWorld.isEmpty() && this.bridge != null) {
            try {
                this.initialWorld = timedSnapshot(true);
                this.latestWorldSnapshots = this.initialWorld;
                for (DeepWorldSnapshot snapshot : this.initialWorld) {
                    this.latestWorldCounts.put(snapshot.name(), new WorldCountsState(
                            snapshot.players(), snapshot.entities(), snapshot.tileEntities(), snapshot.chunks()));
                }
            } catch (Throwable t) {
                this.platform.getPlugin().log(Level.WARNING, "Failed to capture initial deep world snapshot", t);
            }
        }
        if (this.cachedServerSettings == null && this.bridge != null) {
            try {
                this.cachedServerSettings = this.bridge.collectServerSettings();
            } catch (Throwable t) {
                this.platform.getPlugin().log(Level.WARNING, "Failed to collect deep server settings", t);
                this.cachedServerSettings = Collections.emptyMap();
            }
        }
        this.startHookCost = System.nanoTime() - t0;
        addHookOverhead(this.startHookCost);
    }

    void onTickEnd(double durationMs) {
        long before = System.nanoTime();
        synchronized (this) {
            this.hookWaitMaxNanos.accumulateAndGet(System.nanoTime() - before, Math::max);
            onTickEndLocked(durationMs, before);
        }
    }

    private void onTickEndLocked(double durationMs, long t0) {
        if (!this.config.enabled() || this.stopped) {
            return;
        }
        long endNanos = t0;
        long durationNanos = (long) (Math.max(0.0d, durationMs) * 1_000_000d);
        long tickStart = endNanos - durationNanos;
        if (Double.isNaN(durationMs) || durationMs <= 0.0d) {
            if (this.tickStartNanos > 0 && endNanos >= this.tickStartNanos) {
                tickStart = this.tickStartNanos;
                durationNanos = endNanos - tickStart;
                durationMs = durationNanos / 1_000_000d;
            } else {
                durationMs = 0.0d;
                tickStart = endNanos;
            }
        }
        long offsetMs = Math.max(0L, (tickStart - this.startNanos) / 1_000_000L);
        boolean slow = durationMs >= this.config.slowTickThresholdMs();

        TickRecord record = new TickRecord(this.currentTick, offsetMs, tickStart, endNanos, durationMs, slow);
        this.ticks.add(record);
        this.completedTicks++;
        this.tickRing.addLast(record);
        while (this.tickRing.size() > this.config.spikePreRollTicks()) {
            this.tickRing.removeFirst();
        }

        if (slow && this.config.slowTickSamples()) {
            this.samples.registerSlowTick(this.currentTick, tickStart, endNanos, offsetMs, durationMs);
            Map<String, String> data = new LinkedHashMap<>();
            data.put("tick", Integer.toString(this.currentTick));
            data.put("duration_ms", String.format(Locale.ROOT, "%.3f", durationMs));
            addTimelineEventLocked(offsetMs, (long) durationMs, "slow_tick", "tick " + this.currentTick + " slow", data);
        }

        if (durationMs >= this.config.spikeThresholdMs() && this.spikes.size() < this.config.maxSpikeCaptures()) {
            SpikeCaptureBuilder capture = snapshotSpike(offsetMs, this.currentTick, durationMs, "tick_mspt", true);
            if (capture != null) {
                this.spikes.add(capture);
                Map<String, String> data = new LinkedHashMap<>();
                data.put("tick", Integer.toString(this.currentTick));
                data.put("duration_ms", String.format(Locale.ROOT, "%.3f", durationMs));
                addTimelineEventLocked(offsetMs, (long) durationMs, "spike", "mspt spike " + String.format(Locale.ROOT, "%.2fms", durationMs), data);
            }
        }

        if (this.pendingChunkUnloads >= CHUNK_UNLOAD_BATCH_THRESHOLD) {
            Map<String, String> data = new LinkedHashMap<>();
            data.put("count", Long.toString(this.pendingChunkUnloads));
            data.put("threshold", Integer.toString(CHUNK_UNLOAD_BATCH_DEFAULT));
            int i = 0;
            for (Map.Entry<String, Long> e : this.pendingChunkUnloadsByWorld.entrySet()) {
                data.put("world." + e.getKey(), Long.toString(e.getValue()));
                if (++i >= 16) {
                    break;
                }
            }
            addTimelineEventLocked(offsetMs, 0, "chunk_unload_batch", this.pendingChunkUnloads + " chunks unloaded", data);
        }
        this.pendingChunkUnloads = 0;
        this.pendingChunkUnloadsByWorld.clear();

        if (this.config.worldTracking() && this.bridge != null) {
            long w0 = System.nanoTime();
            try {
                boolean sample = this.completedTicks % this.config.worldSampleIntervalTicks() == 0;
                boolean detailed = this.completedTicks % this.config.worldSnapshotIntervalTicks() == 0;
                if (sample || detailed) {
                    List<DeepWorldSnapshot> snapshots = timedSnapshot(detailed);
                    if (sample) {
                        recordWorldSampleLocked(snapshots, endNanos);
                    }
                    if (detailed && snapshots != null) {
                        this.latestWorldSnapshots = snapshots;
                    }
                }
            } catch (Throwable t) {
                this.platform.getPlugin().log(Level.WARNING, "Failed to capture deep world sample", t);
            } finally {
                this.worldHookTotalNanos.addAndGet(System.nanoTime() - w0);
            }
        }

        long endCost = System.nanoTime() - t0;
        addHookOverhead(endCost);
        long pair = this.startHookCost + endCost;
        this.startHookCost = 0;
        this.hookCount++;
        if (pair >= 1_000_000L) {
            this.hookGe1ms++;
        }
        this.hookPairMax = Math.max(pair, this.hookPairMax);
        long micros = (pair + 999L) / 1000L;
        if (micros < this.hookMicros.length) {
            this.hookMicros[(int) micros]++;
        }
    }

    private SpikeCaptureBuilder snapshotSpike(long offsetMs, int tick, double durationMs, String trigger, boolean startBurst) {
        List<TickRecord> preRoll = new ArrayList<>(this.tickRing);
        long preRollWindowMs = 5000L;
        if (!preRoll.isEmpty()) {
            preRollWindowMs = Math.max(1000L, offsetMs - preRoll.get(0).offsetMs + 1000L);
        }
        List<SparkDeepProtos.TimelineEvent> context = new ArrayList<>();
        long minEventOffset = Math.max(0L, offsetMs - preRollWindowMs);
        for (SparkDeepProtos.TimelineEvent event : this.recentEvents) {
            if (event.getOffsetMs() >= minEventOffset) {
                context.add(event);
            }
        }
        Map<String, SparkDeepProtos.WorldCounts> worldCounts = new LinkedHashMap<>();
        int players = 0;
        for (Map.Entry<String, WorldCountsState> e : this.latestWorldCounts.entrySet()) {
            WorldCountsState state = e.getValue();
            worldCounts.put(e.getKey(), SparkDeepProtos.WorldCounts.newBuilder()
                    .setPlayers(state.players)
                    .setEntities(state.entities)
                    .setTileEntities(state.tileEntities)
                    .setChunks(state.chunks)
                    .build());
            players += state.players;
        }

        SpikeCaptureBuilder builder = new SpikeCaptureBuilder(this.spikes.size(), tick, offsetMs, durationMs, trigger);
        builder.preRoll = preRoll;
        builder.contextEvents = context;
        builder.worldCounts = worldCounts;
        builder.players = players;
        if (startBurst && this.config.spikeBurstEnabled()) {
            builder.burst = startSpikeBurst(offsetMs);
        }
        return builder;
    }

    private final DeepPlatformBridge.WorldEventListener worldListener = new DeepPlatformBridge.WorldEventListener() {
        @Override
        public void onChunkLoad(String world) {
            recordWorldDelta(world, 0);
        }

        @Override
        public void onChunkUnload(String world) {
            recordWorldDelta(world, 1);
            synchronized (DeepProfileCollector.this) {
                DeepProfileCollector.this.pendingChunkUnloads++;
                String key = world == null ? "unknown" : world;
                Long previous = DeepProfileCollector.this.pendingChunkUnloadsByWorld.get(key);
                DeepProfileCollector.this.pendingChunkUnloadsByWorld.put(key, previous == null ? 1L : previous + 1L);
            }
        }

        @Override
        public void onEntitySpawn(String world, String entityType) {
            recordWorldDelta(world, 2);
        }

        @Override
        public void onEntityRemove(String world, String entityType) {
            recordWorldDelta(world, 3);
        }

        @Override
        public void onWorldSave(String world) {
            long t0 = System.nanoTime();
            synchronized (DeepProfileCollector.this) {
                if (DeepProfileCollector.this.stopped) {
                    return;
                }
                Map<String, String> data = new LinkedHashMap<>();
                data.put("world", world == null ? "unknown" : world);
                addTimelineEventLocked(offsetNowMs(), 0, "world_save", "save " + world, data);
            }
            worldHookTotalNanos.addAndGet(System.nanoTime() - t0);
        }

        @Override
        public void onPlayerJoin(String world, String playerName) {
            long t0 = System.nanoTime();
            synchronized (DeepProfileCollector.this) {
                if (DeepProfileCollector.this.stopped) {
                    return;
                }
                Map<String, String> data = new LinkedHashMap<>();
                data.put("world", world == null ? "unknown" : world);
                data.put("player", playerName == null ? "unknown" : playerName);
                addTimelineEventLocked(offsetNowMs(), 0, "player_join", playerName + " joined", data);
            }
            worldHookTotalNanos.addAndGet(System.nanoTime() - t0);
        }

        @Override
        public void onPlayerQuit(String world, String playerName) {
            long t0 = System.nanoTime();
            synchronized (DeepProfileCollector.this) {
                if (DeepProfileCollector.this.stopped) {
                    return;
                }
                Map<String, String> data = new LinkedHashMap<>();
                data.put("world", world == null ? "unknown" : world);
                data.put("player", playerName == null ? "unknown" : playerName);
                addTimelineEventLocked(offsetNowMs(), 0, "player_quit", playerName + " quit", data);
            }
            worldHookTotalNanos.addAndGet(System.nanoTime() - t0);
        }
    };

    private synchronized void recordWorldDelta(String world, int index) {
        if (this.stopped) {
            return;
        }
        String key = world == null ? "unknown" : world;
        long[] deltas = this.worldDeltas.get(key);
        if (deltas == null) {
            deltas = new long[4];
            this.worldDeltas.put(key, deltas);
        }
        deltas[index]++;
    }

    private void recordWorldSampleLocked(List<DeepWorldSnapshot> snapshots, long endNanos) {
        long offsetMs = Math.max(0L, (endNanos - this.startNanos) / 1_000_000L);
        WorldFrame frame = new WorldFrame(offsetMs, snapshots, this.latestWorldCounts, this.worldDeltas);
        // Ownership transfers under the collector lock. Future events use new arrays.
        this.worldDeltas = new LinkedHashMap<>();
        if (!frame.counts.isEmpty()) {
            this.worldSamples.add(frame);
        }
    }

    // Keep the tick path free of protobuf generation. Each frame holds only
    // immutable count values and the completed interval's private deltas.
    static final class WorldFrame {
        final long offsetMs;
        private final Map<String, WorldCountsState> counts = new LinkedHashMap<>();
        private final Map<String, long[]> deltas;

        WorldFrame(long offsetMs, List<DeepWorldSnapshot> snapshots, Map<String, WorldCountsState> latest,
                   Map<String, long[]> deltas) {
            this.offsetMs = offsetMs;
            this.deltas = deltas;
            if (snapshots != null) {
                for (DeepWorldSnapshot snapshot : snapshots) {
                    WorldCountsState state = new WorldCountsState(snapshot.players(), snapshot.entities(),
                            snapshot.tileEntities(), snapshot.chunks());
                    latest.put(snapshot.name(), state);
                    this.counts.put(snapshot.name(), state);
                }
            }
            for (String world : deltas.keySet()) {
                this.counts.putIfAbsent(world, latest.get(world));
            }
        }

        SparkDeepProtos.WorldSample toProto() {
            SparkDeepProtos.WorldSample.Builder sample = SparkDeepProtos.WorldSample.newBuilder().setOffsetMs(this.offsetMs);
            for (Map.Entry<String, WorldCountsState> entry : this.counts.entrySet()) {
                WorldCountsState state = entry.getValue();
                SparkDeepProtos.WorldCounts.Builder builder = SparkDeepProtos.WorldCounts.newBuilder();
                if (state != null) {
                    builder.setPlayers(state.players).setEntities(state.entities)
                            .setTileEntities(state.tileEntities).setChunks(state.chunks);
                }
                long[] delta = this.deltas.get(entry.getKey());
                if (delta != null) {
                    builder.setChunksLoaded(delta[0]).setChunksUnloaded(delta[1])
                            .setEntitiesSpawned(delta[2]).setEntitiesRemoved(delta[3]);
                }
                sample.putWorlds(entry.getKey(), builder.build());
            }
            return sample.build();
        }
    }

    private void onGarbageCollection(GarbageCollectionNotificationInfo info) {
        long t0 = System.nanoTime();
        try {
            long durationMs = Math.max(0L, info.getGcInfo().getDuration());
            long durationNanos = durationMs * 1_000_000L;
            long endOffsetNanos = System.nanoTime() - this.startNanos;
            long startOffsetMs = Math.max(0L, (endOffsetNanos - durationNanos) / 1_000_000L);

            long heapBefore = 0;
            long heapAfter = 0;
            List<SparkDeepProtos.MemoryPoolUsage.Builder> before = new ArrayList<>();
            List<SparkDeepProtos.MemoryPoolUsage.Builder> after = new ArrayList<>();
            Map<String, MemoryUsage> beforeMap = info.getGcInfo().getMemoryUsageBeforeGc();
            Map<String, MemoryUsage> afterMap = info.getGcInfo().getMemoryUsageAfterGc();
            for (Map.Entry<String, MemoryUsage> e : beforeMap.entrySet()) {
                if (!this.heapPoolNames.contains(e.getKey())) {
                    continue;
                }
                MemoryUsage usage = e.getValue();
                heapBefore += usage.getUsed();
                before.add(SparkDeepProtos.MemoryPoolUsage.newBuilder()
                        .setName(e.getKey())
                        .setUsed(usage.getUsed())
                        .setCommitted(usage.getCommitted())
                        .setMax(Math.max(0L, usage.getMax())));
            }
            for (Map.Entry<String, MemoryUsage> e : afterMap.entrySet()) {
                if (!this.heapPoolNames.contains(e.getKey())) {
                    continue;
                }
                MemoryUsage usage = e.getValue();
                heapAfter += usage.getUsed();
                after.add(SparkDeepProtos.MemoryPoolUsage.newBuilder()
                        .setName(e.getKey())
                        .setUsed(usage.getUsed())
                        .setCommitted(usage.getCommitted())
                        .setMax(Math.max(0L, usage.getMax())));
            }

            String action = info.getGcAction() == null ? "" : info.getGcAction();
            String cause = info.getGcCause() == null ? "" : info.getGcCause();
            String collector = info.getGcName() == null ? "" : info.getGcName();
            boolean concurrent = action.toLowerCase(Locale.ROOT).contains("concurrent") ||
                    collector.toLowerCase(Locale.ROOT).contains("concurrent");

            SparkDeepProtos.GcEvent.Builder event = SparkDeepProtos.GcEvent.newBuilder()
                    .setStartOffsetMs(startOffsetMs)
                    .setDurationMs(durationMs)
                    .setCollector(collector)
                    .setAction(action)
                    .setCause(cause)
                    .setHeapBefore(heapBefore)
                    .setHeapAfter(heapAfter)
                    .setConcurrent(concurrent);
            for (SparkDeepProtos.MemoryPoolUsage.Builder pool : before) {
                event.addBefore(pool);
            }
            for (SparkDeepProtos.MemoryPoolUsage.Builder pool : after) {
                event.addAfter(pool);
            }

            synchronized (this) {
                if (this.stopped) {
                    return;
                }
                this.gcEvents.add(event.build());
                Map<String, String> data = new LinkedHashMap<>();
                data.put("collector", collector);
                data.put("action", action);
                data.put("cause", cause);
                data.put("heap_before", Long.toString(heapBefore));
                data.put("heap_after", Long.toString(heapAfter));
                data.put("duration_ms", Long.toString(durationMs));
                data.put("concurrent", Boolean.toString(concurrent));
                addTimelineEventLocked(startOffsetMs, durationMs, "gc", collector + ": " + action, data);
            }
        } finally {
            this.gcHookTotalNanos.addAndGet(System.nanoTime() - t0);
        }
    }

    // ---------------------------------------------------------------------
    // Spike bursts
    // ---------------------------------------------------------------------

    private SpikeBurstBuilder startSpikeBurst(long offsetMs) {
        if (this.activeBurst != null) {
            this.spikeBurstsSkipped.incrementAndGet();
            return null;
        }
        if (this.burstExecutor == null) {
            this.burstExecutor = Executors.newSingleThreadScheduledExecutor(new ThreadFactory() {
                @Override
                public Thread newThread(Runnable r) {
                    Thread thread = new Thread(r, "spark-deep-spike-burst");
                    thread.setDaemon(true);
                    return thread;
                }
            });
        }
        final SpikeBurstBuilder burst = new SpikeBurstBuilder(offsetMs, this.config.spikeBurstDurationMs(),
                this.config.spikeBurstIntervalMs());
        this.activeBurst = burst;
        this.spikeBurstsStarted.incrementAndGet();

        final ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
        final long started = System.nanoTime();
        // A delayed sample must not generate a catch-up storm, nor continue
        // calling ThreadMXBean after its results have stopped being consumed.
        burst.samplerTask = this.burstExecutor.scheduleWithFixedDelay(() -> {
            if (burst.finished || System.nanoTime() - started >= TimeUnit.MILLISECONDS.toNanos(burst.durationMs)) {
                return;
            }
            try {
                // Dumping every thread at the burst interval adds load exactly when
                // the server is lagging. When --thread * is active, limit the burst
                // to the platform's default dumper (the Server thread on Paper).
                ThreadInfo[] dumps = this.spikeBurstThreadDumper.dumpThreads(threadBean);
                burst.sample(this.samples, dumps, System.nanoTime(), this.startNanos, this.config.maxSpikeBurstSamples(), this.spikeBurstSamples);
            } catch (Throwable t) {
                burst.error = t.toString();
            }
        }, 0L, burst.intervalMs, TimeUnit.MILLISECONDS);
        this.burstFutures.add(burst.samplerTask);

        ScheduledFuture<?> endTask = this.burstExecutor.schedule(() -> finishBurst(burst, true),
                burst.durationMs, TimeUnit.MILLISECONDS);
        this.burstFutures.add(endTask);
        burst.endTask = endTask;
        return burst;
    }

    private void finishBurst(SpikeBurstBuilder burst, boolean complete) {
        synchronized (burst) {
            if (burst.finished) {
                return;
            }
            burst.finished = true;
            burst.complete = complete && burst.error == null;
            burst.actualDurationMs = Math.max(burst.actualDurationMs,
                    Math.max(0L, (System.nanoTime() - this.startNanos) / 1_000_000L - burst.startOffsetMs));
        }
        synchronized (this) {
            if (this.activeBurst == burst) {
                this.activeBurst = null;
            }
            if (burst.samplerTask != null) {
                burst.samplerTask.cancel(false);
                this.burstFutures.remove(burst.samplerTask);
                burst.samplerTask = null;
            }
            if (burst.endTask != null) {
                burst.endTask.cancel(false);
                this.burstFutures.remove(burst.endTask);
                burst.endTask = null;
            }
        }
    }

    // ---------------------------------------------------------------------
    // Timeline helpers
    // ---------------------------------------------------------------------

    private long offsetNowMs() {
        long delta = System.nanoTime() - this.startNanos;
        return delta <= 0 ? 0 : delta / 1_000_000L;
    }

    public long currentOffsetMs() {
        return offsetNowMs();
    }

    private void addTimelineEventLocked(long offsetMs, long durationMs, String type, String label, Map<String, String> data) {
        if (this.timeline.size() >= MAX_TIMELINE_EVENTS) {
            this.eventsDropped.incrementAndGet();
            return;
        }
        SparkDeepProtos.TimelineEvent.Builder builder = SparkDeepProtos.TimelineEvent.newBuilder()
                .setOffsetMs(Math.max(0L, offsetMs))
                .setDurationMs(Math.max(0L, durationMs))
                .setType(type == null ? "" : type)
                .setLabel(label == null ? "" : label);
        if (data != null) {
            builder.putAllData(data);
        }
        SparkDeepProtos.TimelineEvent event = builder.build();
        this.timeline.add(event);
        this.recentEvents.addLast(event);
        while (this.recentEvents.size() > MAX_RECENT_EVENTS) {
            this.recentEvents.removeFirst();
        }
        this.eventsRecorded.incrementAndGet();
    }

    private void addHookOverhead(long nanos) {
        if (nanos <= 0) {
            return;
        }
        this.hookTotalNanos.addAndGet(nanos);
        long previous = this.hookMaxNanos.get();
        while (nanos > previous && !this.hookMaxNanos.compareAndSet(previous, nanos)) {
            previous = this.hookMaxNanos.get();
        }
    }

    // ---------------------------------------------------------------------
    // Export
    // ---------------------------------------------------------------------

    public synchronized void writeToProto(SparkSamplerProtos.SamplerData.Builder samplerProto,
                                          ClassSourceLookup classSourceLookup, ClassFinder classFinder) {
        long exportStart = System.nanoTime();
        if (!this.started) {
            return;
        }

        DeepProfileData.Builder data = DeepProfileData.newBuilder()
                .setFormat(FORMAT)
                .setFormatVersion(FORMAT_VERSION);

        List<SparkDeepProtos.Frame> frames = this.samples.exportFrames();
        for (SparkDeepProtos.Frame frame : frames) {
            data.addFrames(frame);
        }

        List<SparkDeepProtos.SampleBucket> sampleBuckets = this.samples.exportSampleBuckets();
        for (SparkDeepProtos.SampleBucket bucket : sampleBuckets) {
            data.addSampleBuckets(bucket);
        }

        Map<String, String> classSources = new LinkedHashMap<>();
        Map<String, String> existingSources = samplerProto.getClassSourcesMap();
        Set<String> frameClasses = new HashSet<>();
        for (SparkDeepProtos.Frame frame : frames) {
            if (!frame.getClassName().isEmpty() && !frame.getClassName().equals("native")) {
                frameClasses.add(frame.getClassName());
            }
        }
        for (String className : frameClasses) {
            String source = existingSources.get(className);
            if (source == null && classSourceLookup != null && classSourceLookup != ClassSourceLookup.NO_OP) {
                try {
                    Class<?> clazz = classFinder == null ? null : classFinder.findClass(className);
                    if (clazz != null) {
                        source = classSourceLookup.identify(clazz);
                    }
                } catch (Throwable ignored) {
                    // best-effort attribution
                }
            }
            if (source != null && !source.isEmpty()) {
                classSources.put(className, source);
            }
        }
        data.putAllClassSources(classSources);

        // metadata
        long nowWall = this.stopped && this.stopWallTimeMs > 0 ? this.stopWallTimeMs : System.currentTimeMillis();
        long durationMs = Math.max(0L, this.stopped ? nowWall - this.startWallTimeMs : nowWall - this.startWallTimeMs);

        String eventLabel = this.eventId == null ? "" : this.eventId;
        if (this.mode == SamplerMode.ALLOCATION) {
            eventLabel = "alloc";
        } else if (this.mode == SamplerMode.LOCK) {
            eventLabel = "lock";
        }
        SparkDeepProtos.DeepMetadata.Builder metadata = SparkDeepProtos.DeepMetadata.newBuilder()
                .setSource(this.config.sourceTag())
                .setLaunchReason(this.autoTriggered ? "auto" : this.config.launchReason())
                .setMode(modeName(this.mode))
                .setEvent(eventLabel)
                .setEngine(this.engineName == null ? "" : this.engineName)
                .setEngineVersion(this.engineVersion == null ? "" : this.engineVersion)
                .setSamplingInterval(this.mode == SamplerMode.ALLOCATION ? this.samplingInterval : this.samplingInterval / 1000d)
                .setSamplingIntervalUnit(this.mode == SamplerMode.ALLOCATION ? "bytes" : "ms")
                .setSampleValueUnit(this.mode == SamplerMode.ALLOCATION ? "bytes" : this.mode == SamplerMode.LOCK ? "ns" : "us")
                .setThreadDumperType(threadDumperType(this.threadDumper))
                .addAllThreadInclude(this.config.threadInclude())
                .addAllThreadExclude(this.config.threadExclude())
                .setThreadGrouper(this.threadGrouper == null ? "" : this.threadGrouper.asProto().name())
                .setBackground(this.background)
                .setIgnoreSleeping(this.ignoreSleeping)
                .setAllocationLiveOnly(this.allocLiveOnly)
                .setOnlyTicksOver(this.onlyTicksOver)
                .setDeepEnabled(this.config.enabled())
                .setSlowTickThresholdMs(this.config.slowTickThresholdMs())
                .setSpikeThresholdMs(this.config.spikeThresholdMs())
                .setSpikePrerollTicks(this.config.spikePreRollTicks())
                .setSpikeBurstEnabled(this.config.spikeBurstEnabled())
                .setSpikeBurstDurationMs(this.config.spikeBurstDurationMs())
                .setSpikeBurstIntervalMs(this.config.spikeBurstIntervalMs())
                .setDeepResolutionMs(this.config.deepResolutionMs())
                .setStartWallTimeMs(this.startWallTimeMs)
                .setDurationMs(durationMs)
                .setSparkVersion(this.platform.getPlugin().getVersion());

        PlatformInfo platformInfo = this.platform.getPlugin().getPlatformInfo();
        if (platformInfo != null) {
            metadata.setPlatformName(platformInfo.getName() == null ? "" : platformInfo.getName())
                    .setPlatformVersion(platformInfo.getVersion() == null ? "" : platformInfo.getVersion())
                    .setMinecraftVersion(platformInfo.getMinecraftVersion() == null ? "" : platformInfo.getMinecraftVersion());
        }

        metadata.putAllRuntime(DeepMetadataHelper.collectRuntime());
        metadata.putAllServerSettings(this.fileSettings);
        if (this.cachedServerSettings != null) {
            metadata.putAllServerSettings(this.cachedServerSettings);
        }
        metadata.putAllConfigHashes(this.cachedConfigHashes);
        if (this.cachedConfigHash != null) {
            metadata.setConfigHash(this.cachedConfigHash);
        }
        for (DeepWorldSnapshot snapshot : this.initialWorld) {
            metadata.addInitialWorld(toProto(snapshot));
        }
        for (DeepWorldSnapshot snapshot : this.latestWorldSnapshots) {
            metadata.addFinalWorld(toProto(snapshot));
        }

        Map<String, String> parameters = new LinkedHashMap<>();
        parameters.put("slow_tick_threshold_ms", Integer.toString(this.config.slowTickThresholdMs()));
        parameters.put("spike_threshold_ms", Integer.toString(this.config.spikeThresholdMs()));
        parameters.put("spike_preroll_ticks", Integer.toString(this.config.spikePreRollTicks()));
        parameters.put("spike_burst_enabled", Boolean.toString(this.config.spikeBurstEnabled()));
        parameters.put("spike_burst_duration_ms", Integer.toString(this.config.spikeBurstDurationMs()));
        parameters.put("spike_burst_interval_ms", Integer.toString(this.config.spikeBurstIntervalMs()));
        parameters.put("deep_resolution_ms", Integer.toString(this.config.deepResolutionMs()));
        parameters.put("sample_value_unit", this.mode == SamplerMode.ALLOCATION ? "bytes" : this.mode == SamplerMode.LOCK ? "ns" : "us");
        parameters.put("allocation_live_only", Boolean.toString(this.allocLiveOnly));
        metadata.putAllParameters(parameters);
        data.setMetadata(metadata);

        // GC events
        List<SparkDeepProtos.GcEvent> gcCopy = new ArrayList<>(this.gcEvents);
        Collections.sort(gcCopy, Comparator.comparingLong(SparkDeepProtos.GcEvent::getStartOffsetMs));
        for (SparkDeepProtos.GcEvent event : gcCopy) {
            data.addGcEvents(event);
        }

        // ticks + summary
        List<TickRecord> tickCopy = new ArrayList<>(this.ticks);
        Collections.sort(tickCopy, Comparator.comparingLong((TickRecord t) -> t.offsetMs).thenComparingInt(t -> t.tick));
        List<SparkDeepProtos.Tick> protoTicks = new ArrayList<>(tickCopy.size());
        for (TickRecord tick : tickCopy) {
            SparkDeepProtos.Tick protoTick = SparkDeepProtos.Tick.newBuilder()
                    .setTick(tick.tick < 0 ? 0 : tick.tick)
                    .setStartOffsetMs(tick.offsetMs)
                    .setDurationMs(tick.durationMs)
                    .setSlow(tick.slow)
                    .build();
            protoTicks.add(protoTick);
            data.addTicks(protoTick);
        }
        data.setTickSummary(summarizeTicks(protoTicks, this.config.slowTickThresholdMs()));

        // timeline + markers
        List<SparkDeepProtos.TimelineEvent> timelineCopy = new ArrayList<>(this.timeline);
        Collections.sort(timelineCopy, Comparator.comparingLong(SparkDeepProtos.TimelineEvent::getOffsetMs)
                .thenComparing(SparkDeepProtos.TimelineEvent::getType));
        for (SparkDeepProtos.TimelineEvent event : timelineCopy) {
            data.addTimeline(event);
        }
        List<SparkDeepProtos.Marker> markerCopy = new ArrayList<>(this.markers);
        Collections.sort(markerCopy, Comparator.comparingLong(SparkDeepProtos.Marker::getOffsetMs));
        for (SparkDeepProtos.Marker marker : markerCopy) {
            data.addMarkers(marker);
        }

        // world samples
        List<WorldFrame> worldCopy = new ArrayList<>(this.worldSamples);
        worldCopy.sort(Comparator.comparingLong(frame -> frame.offsetMs));
        for (WorldFrame frame : worldCopy) {
            data.addWorldSamples(frame.toProto());
        }

        // spikes
        List<SpikeCaptureBuilder> spikeCopy = new ArrayList<>(this.spikes);
        Collections.sort(spikeCopy, Comparator.comparingLong(s -> s.offsetMs));
        for (int i = 0; i < spikeCopy.size(); i++) {
            data.addSpikes(spikeCopy.get(i).toProto(i));
        }

        // slow ticks
        for (SparkDeepProtos.SlowTick slow : this.samples.exportSlowTicks()) {
            data.addSlowTicks(slow);
        }

        // allocation/lock
        for (SparkDeepProtos.AllocBucket bucket : this.samples.exportAllocBuckets()) {
            data.addAllocBuckets(bucket);
        }
        for (SparkDeepProtos.AllocClass clazz : this.samples.exportAllocClasses()) {
            data.addAllocClasses(clazz);
        }
        for (SparkDeepProtos.LockClass lock : this.samples.exportLockClasses()) {
            data.addLockClasses(lock);
        }

        // thread states
        for (SparkDeepProtos.ThreadStateStat stat : this.samples.exportThreadStates()) {
            data.addThreadStates(stat);
        }

        // native
        SparkDeepProtos.NativeSummary.Builder nativeSummary = SparkDeepProtos.NativeSummary.newBuilder()
                .setSamples(this.samples.nativeSamples())
                .setValue(this.samples.nativeValue());
        for (SparkDeepProtos.NativeFrame frame : this.samples.exportNativeFrames(50)) {
            nativeSummary.addTop(frame);
        }
        data.setNativeSummary(nativeSummary);

        // JVM events
        appendJvmEvents(data, durationMs);

        // plugin/task attribution
        DeepProfileData analysisInput = data.build();
        try {
            for (SparkDeepProtos.PluginStat stat : DeepAnalysis.computePluginStats(analysisInput)) {
                data.addPluginStats(stat);
            }
            for (SparkDeepProtos.ScheduledTaskStat stat : DeepAnalysis.computeScheduledTasks(analysisInput)) {
                data.addScheduledTasks(stat);
            }
        } catch (Throwable t) {
            this.platform.getPlugin().log(Level.WARNING, "Failed to compute deep attribution", t);
        }

        // triggers / auto state
        for (SparkDeepProtos.TriggerRecord trigger : this.triggers) {
            data.addTriggers(trigger);
        }
        if (this.autoTriggered) {
            SparkDeepProtos.AutoCaptureState.Builder auto = SparkDeepProtos.AutoCaptureState.newBuilder()
                    .setAutoTriggered(true)
                    .setTriggerReason(this.autoReason)
                    .setTriggerOffsetMs(this.autoOffsetMs)
                    .setPostSeconds(this.autoPostSeconds);
            auto.putAllTriggerDetails(this.autoDetails);
            data.setAutoCapture(auto);
        }

        // overhead
        SparkDeepProtos.ProfilerOverhead.Builder overhead = SparkDeepProtos.ProfilerOverhead.newBuilder()
                .setHookTotalMs(this.hookTotalNanos.get() / 1_000_000d)
                .setHookMaxMs(this.hookMaxNanos.get() / 1_000_000d)
                .setHookWaitMaxMs(this.hookWaitMaxNanos.get() / 1_000_000d)
                .setSlowTicksDropped(this.samples.slowTicksDropped())
                .setSlowQueueOverflows(this.samples.queueOverflows())
                .setSlowQueueMaxMs(this.samples.queueMaxMs())
                .setRawSamples(this.samples.rawSamples())
                .setSamplesRecorded(this.samples.recordedSamples())
                .setSamplesDropped(this.samples.droppedSamples())
                .setSlowTickStacksDropped(this.samples.slowTickStacksDropped())
                .setEventsRecorded(this.eventsRecorded.get())
                .setEventsDropped(this.eventsDropped.get())
                .setSpikeBurstsStarted(this.spikeBurstsStarted.get())
                .setSpikeBurstsSkipped(this.spikeBurstsSkipped.get())
                .setSpikeBurstSamples(this.spikeBurstSamples.get())
                .setParseDurationMs(this.parseTotalNanos / 1_000_000d)
                .setJvmEventsRecorded(this.jvmEventsRecorded.get())
                .setRingBufferCapacity(this.config.spikePreRollTicks())
                .setTickHookP99UpperMs(hookP99UpperMs())
                .setTickHookCount(this.hookCount)
                .setTickHookGe1Ms(this.hookGe1ms)
                .setWorldSnapshotCount(this.snapshotCount)
                .setWorldSnapshotMaxMs(this.snapshotMax / 1_000_000d)
                .setWorldSnapshotTotalMs(this.snapshotTotal / 1_000_000d)
                .setWorldHookTotalMs(this.worldHookTotalNanos.get() / 1_000_000d)
                .setGcHookTotalMs(this.gcHookTotalNanos.get() / 1_000_000d);
        overhead.setExportDurationMs((System.nanoTime() - exportStart) / 1_000_000d);
        data.setOverhead(overhead);

        samplerProto.setDeepProfile(data.build());
    }

    private void appendJvmEvents(DeepProfileData.Builder data, long durationMs) {
        if (this.jvmEvents == null || this.jvmEvents == DeepJvmEvents.EMPTY) {
            return;
        }
        List<DeepJvmEvents.SafepointData> safepoints = new ArrayList<>(this.jvmEvents.safepoints());
        Collections.sort(safepoints, Comparator.comparingLong(DeepJvmEvents.SafepointData::startWallTimeMs));
        double spTotal = 0;
        double spMax = 0;
        int spOver10 = 0;
        for (DeepJvmEvents.SafepointData sp : safepoints) {
            long offset = clampOffset(sp.startWallTimeMs() - this.startWallTimeMs, durationMs);
            double ms = sp.durationNanos() / 1_000_000d;
            SparkDeepProtos.SafepointEvent event = SparkDeepProtos.SafepointEvent.newBuilder()
                    .setOffsetMs(offset)
                    .setDurationMs(ms)
                    .setOperation(sp.operation() == null ? "" : sp.operation())
                    .build();
            data.addSafepointEvents(event);
            spTotal += ms;
            spMax = Math.max(spMax, ms);
            if (ms >= 10.0d) {
                spOver10++;
                Map<String, String> detail = new LinkedHashMap<>();
                detail.put("duration_ms", String.format(Locale.ROOT, "%.3f", ms));
                if (sp.operation() != null && !sp.operation().isEmpty()) {
                    detail.put("operation", sp.operation());
                }
                addJvmTimeline(data, offset, (long) ms, "safepoint", "safepoint " + String.format(Locale.ROOT, "%.2fms", ms), detail);
            }
        }
        data.setSafepointSummary(SparkDeepProtos.SafepointSummary.newBuilder()
                .setCount(safepoints.size())
                .setTotalMs(spTotal)
                .setMaxMs(spMax)
                .setOver10Ms(spOver10)
                .build());

        List<DeepJvmEvents.CompileData> compiles = new ArrayList<>(this.jvmEvents.compilations());
        Collections.sort(compiles, Comparator.comparingLong(DeepJvmEvents.CompileData::startWallTimeMs));
        double cTotal = 0;
        double cMax = 0;
        int failed = 0;
        for (DeepJvmEvents.CompileData compile : compiles) {
            long offset = clampOffset(compile.startWallTimeMs() - this.startWallTimeMs, durationMs);
            double ms = compile.durationNanos() / 1_000_000d;
            data.addCompilationEvents(SparkDeepProtos.CompilationEvent.newBuilder()
                    .setOffsetMs(offset)
                    .setDurationMs(ms)
                    .setMethod(compile.method() == null ? "" : compile.method())
                    .setCodeSizeBytes(Math.max(0L, compile.codeSizeBytes()))
                    .build());
            cTotal += ms;
            cMax = Math.max(cMax, ms);
            if (!compile.succeeded()) {
                failed++;
            }
            if (ms >= 5.0d) {
                Map<String, String> detail = new LinkedHashMap<>();
                detail.put("duration_ms", String.format(Locale.ROOT, "%.3f", ms));
                detail.put("method", compile.method() == null ? "" : compile.method());
                addJvmTimeline(data, offset, (long) ms, "jit_compile", "compile " + compile.method(), detail);
            }
        }
        data.setCompilationSummary(SparkDeepProtos.CompilationSummary.newBuilder()
                .setCount(compiles.size())
                .setTotalMs(cTotal)
                .setMaxMs(cMax)
                .setFailedCount(failed)
                .build());
    }

    private void addJvmTimeline(DeepProfileData.Builder data, long offset, long durationMs, String type, String label, Map<String, String> detail) {
        data.addTimeline(SparkDeepProtos.TimelineEvent.newBuilder()
                .setOffsetMs(offset)
                .setDurationMs(durationMs)
                .setType(type)
                .setLabel(label == null ? "" : label)
                .putAllData(detail)
                .build());
    }

    private static long clampOffset(long offset, long durationMs) {
        if (offset < 0) {
            return 0;
        }
        if (durationMs > 0 && offset > durationMs) {
            return durationMs;
        }
        return offset;
    }

    private SparkDeepProtos.WorldSnapshot toProto(DeepWorldSnapshot snapshot) {
        SparkDeepProtos.WorldSnapshot.Builder builder = SparkDeepProtos.WorldSnapshot.newBuilder()
                .setName(snapshot.name() == null ? "" : snapshot.name())
                .setEnvironment(snapshot.environment() == null ? "" : snapshot.environment())
                .setPlayers(snapshot.players())
                .setEntities(snapshot.entities())
                .setTileEntities(snapshot.tileEntities())
                .setChunks(snapshot.chunks())
                .putAllEntityTypes(snapshot.entityTypes());
        for (String player : snapshot.playerNames()) {
            builder.addPlayerNames(player);
        }
        return builder.build();
    }

    private static SparkDeepProtos.TickSummary summarizeTicks(List<SparkDeepProtos.Tick> ticks, int slowThresholdMs) {
        if (ticks.isEmpty()) {
            return SparkDeepProtos.TickSummary.newBuilder().setSlowThresholdMs(slowThresholdMs).build();
        }
        double[] durations = new double[ticks.size()];
        double total = 0;
        double max = 0;
        double min = Double.MAX_VALUE;
        int slow = 0;
        int over25 = 0, over50 = 0, over100 = 0, over200 = 0, over500 = 0;
        for (int i = 0; i < ticks.size(); i++) {
            double d = ticks.get(i).getDurationMs();
            durations[i] = d;
            total += d;
            max = Math.max(max, d);
            min = Math.min(min, d);
            if (d >= slowThresholdMs) slow++;
            if (d >= 25) over25++;
            if (d >= 50) over50++;
            if (d >= 100) over100++;
            if (d >= 200) over200++;
            if (d >= 500) over500++;
        }
        java.util.Arrays.sort(durations);
        return SparkDeepProtos.TickSummary.newBuilder()
                .setCount(durations.length)
                .setMinMs(min)
                .setMeanMs(total / durations.length)
                .setP50Ms(percentile(durations, 0.50d))
                .setP95Ms(percentile(durations, 0.95d))
                .setP99Ms(percentile(durations, 0.99d))
                .setP999Ms(percentile(durations, 0.999d))
                .setMaxMs(max)
                .setSlowThresholdMs(slowThresholdMs)
                .setSlowCount(slow)
                .setOver25Ms(over25)
                .setOver50Ms(over50)
                .setOver100Ms(over100)
                .setOver200Ms(over200)
                .setOver500Ms(over500)
                .setTotalMs(total)
                .build();
    }

    private static double percentile(double[] sorted, double p) {
        if (sorted.length == 0) {
            return 0;
        }
        double rank = p * (sorted.length - 1);
        int lo = (int) Math.floor(rank);
        int hi = (int) Math.ceil(rank);
        if (lo == hi) {
            return sorted[lo];
        }
        double frac = rank - lo;
        return sorted[lo] * (1 - frac) + sorted[hi] * frac;
    }

    private static String modeName(SamplerMode mode) {
        switch (mode) {
            case ALLOCATION:
                return "allocation";
            case LOCK:
                return "lock";
            default:
                return "execution";
        }
    }

    private static String threadDumperType(ThreadDumper dumper) {
        if (dumper == null) {
            return "";
        }
        try {
            if (dumper instanceof ThreadDumper.Filtered) {
                return "FILTERED";
            }
            return dumper.getMetadata().getType().name();
        } catch (Throwable t) {
            return "";
        }
    }

    private static String trim(String value, int max) {
        return value.length() <= max ? value : value.substring(0, max);
    }

    // ---------------------------------------------------------------------
    // Internal value holders
    // ---------------------------------------------------------------------

    private static final class TickRecord {
        final int tick;
        final long offsetMs;
        final long startNanos;
        final long endNanos;
        final double durationMs;
        final boolean slow;

        TickRecord(int tick, long offsetMs, long startNanos, long endNanos, double durationMs, boolean slow) {
            this.tick = tick;
            this.offsetMs = offsetMs;
            this.startNanos = startNanos;
            this.endNanos = endNanos;
            this.durationMs = durationMs;
            this.slow = slow;
        }
    }

    static final class WorldCountsState {
        final int players;
        final int entities;
        final int tileEntities;
        final int chunks;

        WorldCountsState(int players, int entities, int tileEntities, int chunks) {
            this.players = players;
            this.entities = entities;
            this.tileEntities = tileEntities;
            this.chunks = chunks;
        }
    }

    private final class SpikeCaptureBuilder {
        final int index;
        final int tick;
        final long offsetMs;
        final double durationMs;
        final String trigger;
        List<TickRecord> preRoll = Collections.emptyList();
        List<SparkDeepProtos.TimelineEvent> contextEvents = Collections.emptyList();
        Map<String, SparkDeepProtos.WorldCounts> worldCounts = Collections.emptyMap();
        int players;
        SpikeBurstBuilder burst;

        SpikeCaptureBuilder(int index, int tick, long offsetMs, double durationMs, String trigger) {
            this.index = index;
            this.tick = tick;
            this.offsetMs = offsetMs;
            this.durationMs = durationMs;
            this.trigger = trigger;
        }

        SparkDeepProtos.SpikeCapture toProto(int index) {
            SparkDeepProtos.SpikeCapture.Builder builder = SparkDeepProtos.SpikeCapture.newBuilder()
                    .setIndex(index)
                    .setTick(Math.max(0, this.tick))
                    .setOffsetMs(this.offsetMs)
                    .setDurationMs(this.durationMs)
                    .setTrigger(this.trigger == null ? "" : this.trigger)
                    .setPlayers(this.players);
            for (TickRecord tick : this.preRoll) {
                builder.addPreRoll(SparkDeepProtos.Tick.newBuilder()
                        .setTick(Math.max(0, tick.tick))
                        .setStartOffsetMs(tick.offsetMs)
                        .setDurationMs(tick.durationMs)
                        .setSlow(tick.slow)
                        .build());
            }
            for (SparkDeepProtos.TimelineEvent event : this.contextEvents) {
                builder.addContextEvents(event);
            }
            builder.putAllWorldCounts(this.worldCounts);
            if (this.burst != null) {
                builder.setBurst(this.burst.toProto());
            }
            return builder.build();
        }
    }

    private final class SpikeBurstBuilder {
        final long startOffsetMs;
        final long durationMs;
        final int intervalMs;
        final Map<String, BurstSample> samples = new LinkedHashMap<>();
        long actualDurationMs;
        long threadSamples;
        boolean complete;
        volatile boolean finished;
        boolean truncated;
        volatile String error;
        ScheduledFuture<?> samplerTask;
        ScheduledFuture<?> endTask;

        SpikeBurstBuilder(long startOffsetMs, long durationMs, int intervalMs) {
            this.startOffsetMs = startOffsetMs;
            this.durationMs = durationMs;
            this.intervalMs = intervalMs;
        }

        synchronized void sample(DeepSampleAccumulator accumulator, ThreadInfo[] dumps, long timeNanos,
                                 long startNanos, int maxSamples, AtomicLong burstSampleCounter) {
            if (this.finished || dumps == null) {
                return;
            }
            long offsetMs = Math.max(this.startOffsetMs, (timeNanos - startNanos) / 1_000_000L);
            this.actualDurationMs = Math.max(this.actualDurationMs, offsetMs - this.startOffsetMs);
            double value = this.intervalMs * 1000.0d;
            for (ThreadInfo info : dumps) {
                if (info == null || info.getThreadName() == null || info.getStackTrace() == null || info.getStackTrace().length == 0) {
                    continue;
                }
                StackTraceElement[] stack = info.getStackTrace();
                int[] frameIds = accumulator.frameIds(stack);
                String thread = info.getThreadName();
                String state = info.getThreadState() == null ? "UNKNOWN" : DeepSampleAccumulator.normalizeState(info.getThreadState().name());
                String key = thread + '\0' + state + '\0' + java.util.Arrays.toString(frameIds);
                BurstSample existing = this.samples.get(key);
                if (existing != null) {
                    existing.value += value;
                    existing.count++;
                } else if (this.samples.size() < maxSamples) {
                    this.samples.put(key, new BurstSample(thread, state, frameIds, value, 1));
                } else {
                    this.truncated = true;
                }
                this.threadSamples++;
                if (burstSampleCounter != null) {
                    burstSampleCounter.incrementAndGet();
                }
            }
        }

        synchronized SparkDeepProtos.SpikeBurst toProto() {
            SparkDeepProtos.SpikeBurst.Builder builder = SparkDeepProtos.SpikeBurst.newBuilder()
                    .setStartOffsetMs(this.startOffsetMs)
                    .setDurationMs(this.actualDurationMs > 0 ? this.actualDurationMs : this.durationMs)
                    .setIntervalMs(this.intervalMs)
                    .setSampleCount((int) Math.min(Integer.MAX_VALUE, this.threadSamples))
                    .setComplete(this.complete);
            List<BurstSample> list = new ArrayList<>(this.samples.values());
            Collections.sort(list, (a, b) -> Double.compare(b.value, a.value));
            for (BurstSample sample : list) {
                SparkDeepProtos.SampleEntry.Builder entry = SparkDeepProtos.SampleEntry.newBuilder()
                        .setThread(sample.thread)
                        .setState(sample.state)
                        .setValue(sample.value)
                        .setCount(sample.count);
                for (int frame : sample.frames) {
                    entry.addFrames(frame);
                }
                builder.addSamples(entry);
            }
            return builder.build();
        }
    }

    private static final class BurstSample {
        final String thread;
        final String state;
        final int[] frames;
        double value;
        int count;

        BurstSample(String thread, String state, int[] frames, double value, int count) {
            this.thread = thread;
            this.state = state;
            this.frames = frames;
            this.value = value;
            this.count = count;
        }
    }
}
