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
import me.lucko.spark.common.SparkPlatform;
import me.lucko.spark.common.command.sender.CommandSender;
import me.lucko.spark.common.monitor.memory.GarbageCollectionMonitor;
import me.lucko.spark.common.monitor.tick.TickStatistics;
import me.lucko.spark.common.sampler.AbstractSampler;
import me.lucko.spark.common.sampler.Sampler;
import me.lucko.spark.common.sampler.SamplerBuilder;
import me.lucko.spark.common.sampler.ThreadDumper;
import me.lucko.spark.common.sampler.ThreadGrouper;
import me.lucko.spark.common.sampler.java.MergeStrategy;
import me.lucko.spark.common.sampler.source.ClassSourceLookup;
import me.lucko.spark.common.tick.TickReporter;
import me.lucko.spark.common.util.TimeUtil;
import me.lucko.spark.common.util.config.Configuration;
import me.lucko.spark.proto.SparkSamplerProtos;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Automatic profile capture manager.
 *
 * <p>Monitors MSPT, 1-minute TPS, GC pauses and an optional schedule while a
 * background profiler is running. On a trigger it marks the active sampler's deep
 * profile with a pre-roll snapshot, waits for the post-trigger period (capturing a
 * high-rate spike burst) and then saves a labelled {@code .sparkprofile} file into
 * {@code plugins/spark/auto/}, rotating old captures.</p>
 */
public final class DeepAutoCaptureManager implements AutoCloseable {

    private static final String KEY_ENABLED = "deepAutoCaptureEnabled";
    private static final String KEY_MSPT = "deepAutoCaptureMspt";
    private static final String KEY_TPS = "deepAutoCaptureTps";
    private static final String KEY_GC = "deepAutoCaptureGcMs";
    private static final String KEY_POST_SECONDS = "deepAutoCapturePostSeconds";
    private static final String KEY_KEEP = "deepAutoCaptureKeep";
    private static final String KEY_INTERVAL_MINUTES = "deepAutoCaptureIntervalMinutes";
    private static final String KEY_TAG = "deepAutoCaptureTag";
    private static final String KEY_PRE_SECONDS = "deepAutoCapturePreSeconds";

    private final SparkPlatform platform;
    private final Configuration configuration;

    private boolean enabled;
    private int msptThresholdMs;
    private double minTps;
    private int gcThresholdMs;
    private int postSeconds;
    private int keep;
    private int intervalMinutes;
    private String tag;
    private int preSeconds;

    private boolean subscribed;
    private boolean capturing;
    private boolean exporting;
    private Sampler captureSampler;
    private String captureReason;
    private int capturePostTicks;
    private int captureTicks;
    private long lastCaptureEpochMs;
    private long scheduleAnchorEpochMs;
    private int tpsCheckCounter;

    private GarbageCollectionMonitor gcMonitor;
    private TickReporter.Callback tickCallback;

    private final Map<String, String> lastTriggerDetails = new LinkedHashMap<>();
    private final AtomicBoolean monitorStarting = new AtomicBoolean();

    public DeepAutoCaptureManager(SparkPlatform platform) {
        this.platform = platform;
        this.configuration = platform.getConfiguration();
        loadConfig();
    }

    private void loadConfig() {
        this.enabled = this.configuration.getBoolean(KEY_ENABLED, false);
        this.msptThresholdMs = Math.max(1, this.configuration.getInteger(KEY_MSPT, 50));
        this.minTps = parseDouble(this.configuration.getString(KEY_TPS, "18.0"), 18.0d);
        this.gcThresholdMs = Math.max(1, this.configuration.getInteger(KEY_GC, 200));
        this.postSeconds = Math.max(0, this.configuration.getInteger(KEY_POST_SECONDS, 30));
        this.keep = Math.max(1, this.configuration.getInteger(KEY_KEEP, 5));
        this.intervalMinutes = Math.max(0, this.configuration.getInteger(KEY_INTERVAL_MINUTES, 0));
        String configuredTag = this.configuration.getString(KEY_TAG, "auto");
        this.tag = configuredTag == null || configuredTag.isEmpty() ? "auto" : configuredTag;
        this.preSeconds = Math.max(1, this.configuration.getInteger(KEY_PRE_SECONDS, 10));
    }

    public synchronized void start() {
        loadConfig();
        if (this.enabled) {
            subscribe();
            scheduleMonitorStart();
        }
    }

    @Override
    public synchronized void close() {
        unsubscribe();
    }

    public synchronized boolean isEnabled() {
        return this.enabled;
    }

    public synchronized int msptThresholdMs() {
        return this.msptThresholdMs;
    }

    public synchronized double minTps() {
        return this.minTps;
    }

    public synchronized int gcThresholdMs() {
        return this.gcThresholdMs;
    }

    public synchronized int postSeconds() {
        return this.postSeconds;
    }

    public synchronized int keep() {
        return this.keep;
    }

    public synchronized int intervalMinutes() {
        return this.intervalMinutes;
    }

    public synchronized String tag() {
        return this.tag;
    }

    public synchronized int preSeconds() {
        return this.preSeconds;
    }

    public synchronized boolean isCapturing() {
        return this.capturing;
    }

    public synchronized void setEnabled(boolean enabled) {
        this.enabled = enabled;
        this.configuration.setBoolean(KEY_ENABLED, enabled);
        this.configuration.save();
        if (enabled) {
            subscribe();
            this.scheduleAnchorEpochMs = System.currentTimeMillis();
            restartBackgroundForAutoConfig();
        } else {
            unsubscribe();
        }
    }

    private void restartBackgroundForAutoConfig() {
        if (!this.enabled) {
            return;
        }
        Sampler active = this.platform.getSamplerContainer().getActiveSampler();
        if (active != null && active.isRunningInBackground()) {
            this.platform.getPlugin().executeAsync(() -> {
                try {
                    Sampler current = this.platform.getSamplerContainer().getActiveSampler();
                    if (current == active && active.isRunningInBackground()) {
                        this.platform.getSamplerContainer().unsetActiveSampler(active);
                        active.stop(false);
                    }
                    ensureMonitorSampler();
                } catch (Throwable t) {
                    this.platform.getPlugin().log(Level.WARNING, "Failed to restart background profiler for auto-capture config", t);
                }
            });
        } else {
            scheduleMonitorStart();
        }
    }

    public synchronized void setMsptThresholdMs(int value) {
        this.msptThresholdMs = Math.max(1, value);
        this.configuration.setInteger(KEY_MSPT, this.msptThresholdMs);
        this.configuration.save();
    }

    public synchronized void setMinTps(double value) {
        this.minTps = Math.max(0.1d, Math.min(20.0d, value));
        this.configuration.setString(KEY_TPS, Double.toString(this.minTps));
        this.configuration.save();
    }

    public synchronized void setGcThresholdMs(int value) {
        this.gcThresholdMs = Math.max(1, value);
        this.configuration.setInteger(KEY_GC, this.gcThresholdMs);
        this.configuration.save();
    }

    public synchronized void setPostSeconds(int value) {
        this.postSeconds = Math.max(0, value);
        this.configuration.setInteger(KEY_POST_SECONDS, this.postSeconds);
        this.configuration.save();
    }

    public synchronized void setKeep(int value) {
        this.keep = Math.max(1, value);
        this.configuration.setInteger(KEY_KEEP, this.keep);
        this.configuration.save();
    }

    public synchronized void setIntervalMinutes(int value) {
        this.intervalMinutes = Math.max(0, value);
        this.configuration.setInteger(KEY_INTERVAL_MINUTES, this.intervalMinutes);
        this.configuration.save();
    }

    public synchronized void setTag(String value) {
        this.tag = value == null || value.trim().isEmpty() ? "auto" : value.trim();
        this.configuration.setString(KEY_TAG, this.tag);
        this.configuration.save();
    }

    public synchronized void setPreSeconds(int value) {
        this.preSeconds = Math.max(1, value);
        this.configuration.setInteger(KEY_PRE_SECONDS, this.preSeconds);
        this.configuration.save();
    }

    public synchronized List<String> statusLines() {
        List<String> lines = new ArrayList<>();
        lines.add("Auto-capture: " + (this.enabled ? "enabled" : "disabled"));
        lines.add("Triggers: mspt>" + this.msptThresholdMs + "ms, tps<" + this.minTps + ", gc>" + this.gcThresholdMs + "ms" +
                (this.intervalMinutes > 0 ? ", every " + this.intervalMinutes + "m" : ""));
        lines.add("Capture: pre~" + this.preSeconds + "s (ring buffer), post " + this.postSeconds + "s, keep " + this.keep +
                " profiles, tag '" + this.tag + "'");
        lines.add("State: " + (this.capturing ? "capturing (" + this.captureReason + ", " +
                Math.min(this.captureTicks / 20, this.capturePostTicks / 20) + "/" + (this.capturePostTicks / 20) + "s)" :
                this.exporting ? "exporting" : "idle"));
        if (this.lastCaptureEpochMs > 0) {
            long ago = Math.max(0, (System.currentTimeMillis() - this.lastCaptureEpochMs) / 1000L);
            lines.add("Last trigger: " + ago + "s ago (" + this.captureReason + ")");
        }
        return lines;
    }

    public synchronized Map<String, String> lastTriggerDetails() {
        return new LinkedHashMap<>(this.lastTriggerDetails);
    }

    private void subscribe() {
        if (this.subscribed) {
            return;
        }
        this.subscribed = true;
        TickReporter reporter = this.platform.getTickReporter();
        this.tickCallback = this::onTick;
        if (reporter != null) {
            reporter.addCallback(this.tickCallback);
        }
        try {
            this.gcMonitor = new GarbageCollectionMonitor();
            this.gcMonitor.addListener(this::onGc);
        } catch (Throwable t) {
            this.platform.getPlugin().log(Level.WARNING, "Failed to attach auto-capture GC monitor", t);
            this.gcMonitor = null;
        }
    }

    private void unsubscribe() {
        if (!this.subscribed) {
            return;
        }
        this.subscribed = false;
        TickReporter reporter = this.platform.getTickReporter();
        if (reporter != null && this.tickCallback != null) {
            reporter.removeCallback(this.tickCallback);
        }
        this.tickCallback = null;
        if (this.gcMonitor != null) {
            this.gcMonitor.close();
            this.gcMonitor = null;
        }
    }

    private void scheduleMonitorStart() {
        if (this.platform.getSamplerContainer().getActiveSampler() != null) {
            return;
        }
        if (!this.monitorStarting.compareAndSet(false, true)) {
            return;
        }
        this.platform.getPlugin().executeAsync(() -> {
            try {
                ensureMonitorSampler();
            } catch (Throwable t) {
                this.platform.getPlugin().log(Level.WARNING, "Failed to start auto-capture monitor sampler", t);
            } finally {
                this.monitorStarting.set(false);
            }
        });
    }

    private void ensureMonitorSampler() {
        if (!this.enabled) {
            return;
        }
        if (this.platform.getSamplerContainer().getActiveSampler() != null) {
            return;
        }
        if (this.platform.getBackgroundSamplerManager().restartBackgroundSampler()) {
            return;
        }
        DeepProfileConfig deep = this.platform.getBackgroundSamplerManager()
                .buildDeepConfig("background")
                .sourceTag(this.tag)
                .spikePreRollTicks(this.preSeconds * 20);
        Sampler sampler = new SamplerBuilder()
                .background(true)
                .threadDumper(this.platform.getPlugin().getDefaultThreadDumper())
                .threadGrouper(ThreadGrouper.BY_POOL)
                .samplingInterval(10)
                .deepConfig(deep)
                .start(this.platform);
        this.platform.getSamplerContainer().setActiveSampler(sampler);
    }

    private synchronized void onTick(double durationMs) {
        if (!this.enabled) {
            return;
        }
        if (this.exporting) {
            return;
        }
        if (this.capturing) {
            this.captureTicks++;
            if (this.captureTicks >= this.capturePostTicks) {
                finishCapture();
            }
            return;
        }

        Sampler active = this.platform.getSamplerContainer().getActiveSampler();
        if (active == null || !active.isRunningInBackground()) {
            return;
        }

        if (durationMs >= this.msptThresholdMs) {
            Map<String, String> details = new LinkedHashMap<>();
            details.put("tick_ms", String.format(Locale.ROOT, "%.3f", durationMs));
            details.put("threshold_ms", Integer.toString(this.msptThresholdMs));
            beginCapture("mspt", active, details);
            return;
        }

        this.tpsCheckCounter++;
        if (this.tpsCheckCounter >= 20) {
            this.tpsCheckCounter = 0;
            TickStatistics stats = this.platform.getTickStatistics();
            if (stats != null) {
                double tps = stats.tps1Min();
                if (tps > 0.0d && tps < this.minTps) {
                    Map<String, String> details = new LinkedHashMap<>();
                    details.put("tps1m", String.format(Locale.ROOT, "%.3f", tps));
                    details.put("threshold_tps", Double.toString(this.minTps));
                    beginCapture("tps_drop", active, details);
                    return;
                }
            }
        }

        if (this.intervalMinutes > 0) {
            long now = System.currentTimeMillis();
            long anchor = this.scheduleAnchorEpochMs == 0 ? (this.scheduleAnchorEpochMs = now) : this.scheduleAnchorEpochMs;
            if (now - anchor >= this.intervalMinutes * 60_000L) {
                this.scheduleAnchorEpochMs = now;
                Map<String, String> details = new LinkedHashMap<>();
                details.put("interval_minutes", Integer.toString(this.intervalMinutes));
                beginCapture("schedule", active, details);
            }
        }
    }

    private synchronized void onGc(GarbageCollectionNotificationInfo info) {
        if (!this.enabled || this.exporting || this.capturing) {
            return;
        }
        long durationMs = info.getGcInfo().getDuration();
        if (durationMs < this.gcThresholdMs) {
            return;
        }
        Sampler active = this.platform.getSamplerContainer().getActiveSampler();
        if (active == null || !active.isRunningInBackground()) {
            return;
        }
        Map<String, String> details = new LinkedHashMap<>();
        details.put("gc_ms", Long.toString(durationMs));
        details.put("threshold_ms", Integer.toString(this.gcThresholdMs));
        details.put("collector", info.getGcName() == null ? "" : info.getGcName());
        details.put("action", info.getGcAction() == null ? "" : info.getGcAction());
        details.put("cause", info.getGcCause() == null ? "" : info.getGcCause());
        beginCapture("gc_pause", active, details);
    }

    private void beginCapture(String reason, Sampler active, Map<String, String> details) {
        if (!(active instanceof AbstractSampler)) {
            return;
        }
        AbstractSampler sampler = (AbstractSampler) active;
        this.capturing = true;
        this.captureSampler = active;
        this.captureReason = reason;
        this.capturePostTicks = Math.max(1, this.postSeconds * 20);
        this.captureTicks = 0;
        this.lastCaptureEpochMs = System.currentTimeMillis();
        this.lastTriggerDetails.clear();
        this.lastTriggerDetails.putAll(details);
        try {
            sampler.recordAutoTrigger(reason, this.postSeconds, details);
        } catch (Throwable t) {
            this.platform.getPlugin().log(Level.WARNING, "Failed to mark auto-capture trigger", t);
        }
    }

    private void finishCapture() {
        Sampler sampler = this.captureSampler;
        String reason = this.captureReason == null ? "unknown" : this.captureReason;
        this.capturing = false;
        this.exporting = true;
        this.captureSampler = null;
        this.captureReason = null;
        this.captureTicks = 0;
        Map<String, String> details = new LinkedHashMap<>(this.lastTriggerDetails);
        this.platform.getPlugin().executeAsync(() -> exportCapture(sampler, reason, details));
    }

    private void exportCapture(Sampler sampler, String reason, Map<String, String> details) {
        try {
            if (sampler == null || this.platform.getSamplerContainer().getActiveSampler() != sampler) {
                return;
            }
            this.platform.getSamplerContainer().unsetActiveSampler(sampler);
            sampler.stop(false);

            Sampler.ExportProps props = new Sampler.ExportProps()
                    .creator(new CommandSender.Data("AutoCapture", null))
                    .comment("auto-capture: " + reason + " " + details)
                    .mergeStrategy(MergeStrategy.SAME_METHOD)
                    .classSourceLookup(() -> ClassSourceLookup.create(this.platform));
            SparkSamplerProtos.SamplerData data = sampler.toProto(this.platform, props);

            Path dir = this.platform.getPlugin().getPluginDirectory().resolve("auto");
            Files.createDirectories(dir);
            String safeReason = reason.replaceAll("[^a-zA-Z0-9_.-]", "_");
            String fileName = "auto-" + java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")
                    .format(java.time.LocalDateTime.now()) + "-" + safeReason + ".sparkprofile";
            Path target = dir.resolve(fileName);
            Path tmp = dir.resolve(fileName + ".tmp");
            Files.write(tmp, data.toByteArray());
            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicFailed) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
            rotate(dir);
            this.platform.getPlugin().log(Level.INFO,
                    "Auto-capture saved " + target + " (reason: " + reason + ", " + data.getSerializedSize() + " bytes)");
        } catch (Throwable t) {
            this.platform.getPlugin().log(Level.WARNING, "Auto-capture export failed", t);
        } finally {
            synchronized (this) {
                this.exporting = false;
            }
            try {
                ensureMonitorSampler();
            } catch (Throwable t) {
                this.platform.getPlugin().log(Level.WARNING, "Failed to restart profiler after auto-capture", t);
            }
        }
    }

    private void rotate(Path dir) {
        int max = this.keep;
        try (Stream<Path> stream = Files.list(dir)) {
            List<Path> profiles = stream
                    .filter(p -> Files.isRegularFile(p) && p.getFileName().toString().endsWith(".sparkprofile"))
                    .sorted(Comparator.comparingLong((Path p) -> {
                        try {
                            return Files.getLastModifiedTime(p).toMillis();
                        } catch (IOException e) {
                            return 0L;
                        }
                    }).reversed())
                    .collect(Collectors.toList());
            for (int i = max; i < profiles.size(); i++) {
                try {
                    Files.deleteIfExists(profiles.get(i));
                } catch (IOException ignored) {
                    // best-effort retention cleanup
                }
            }
        } catch (IOException e) {
            this.platform.getPlugin().log(Level.WARNING, "Failed to rotate auto-capture profiles", e);
        }
    }

    public List<AutoProfileInfo> listProfiles() {
        Path dir = this.platform.getPlugin().getPluginDirectory().resolve("auto");
        if (!Files.isDirectory(dir)) {
            return Collections.emptyList();
        }
        List<AutoProfileInfo> result = new ArrayList<>();
        try (Stream<Path> stream = Files.list(dir)) {
            for (Path p : stream.collect(Collectors.toList())) {
                if (!Files.isRegularFile(p) || !p.getFileName().toString().endsWith(".sparkprofile")) {
                    continue;
                }
                try {
                    FileTime time = Files.getLastModifiedTime(p);
                    result.add(new AutoProfileInfo(p.getFileName().toString(), Files.size(p), time.toMillis()));
                } catch (IOException ignored) {
                    // skip unreadable entry
                }
            }
        } catch (IOException e) {
            return Collections.emptyList();
        }
        Collections.sort(result, (a, b) -> Long.compare(b.modifiedMs, a.modifiedMs));
        return result;
    }

    private static double parseDouble(String value, double def) {
        if (value == null) {
            return def;
        }
        try {
            return Double.parseDouble(value.trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }

    public static final class AutoProfileInfo {
        public final String name;
        public final long sizeBytes;
        public final long modifiedMs;

        AutoProfileInfo(String name, long sizeBytes, long modifiedMs) {
            this.name = name;
            this.sizeBytes = sizeBytes;
            this.modifiedMs = modifiedMs;
        }
    }
}
