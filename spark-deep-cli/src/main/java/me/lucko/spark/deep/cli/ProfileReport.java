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

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import me.lucko.spark.common.sampler.deep.DeepAnalysis;
import me.lucko.spark.proto.SparkDeepProtos;
import me.lucko.spark.proto.SparkDeepProtos.DeepProfileData;
import me.lucko.spark.proto.SparkProtos;
import me.lucko.spark.proto.SparkSamplerProtos;
import me.lucko.spark.proto.SparkSamplerProtos.SamplerData;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Loads a spark profile and produces machine-readable JSON and Markdown summaries.
 */
final class ProfileReport {

    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().serializeNulls().create();

    final Path file;
    final SamplerData data;
    final DeepProfileData deep;
    final boolean hasDeep;
    final CliOptions options;
    final int windowSeconds;
    final int topN;
    final String rootFilter;
    final String threadFilter;
    final long fromMs;
    final long toMs;
    final long durationMs;
    final String unit;
    final boolean bytesUnit;
    final boolean executionMode;

    private ProfileReport(Path file, SamplerData data, CliOptions options) {
        this.file = file;
        this.data = data;
        this.options = options;
        this.hasDeep = data.hasDeepProfile() && data.getDeepProfile().getFormatVersion() > 0 &&
                "spark-deep".equals(data.getDeepProfile().getFormat());
        this.deep = data.getDeepProfile();
        this.windowSeconds = Math.max(1, options.getInt("window", 60));
        this.topN = Math.max(1, options.getInt("top", 25));
        String rf = options.get("root", null);
        this.rootFilter = rf == null || rf.isEmpty() ? null : rf;
        String tf = options.get("thread", null);
        this.threadFilter = tf == null || tf.isEmpty() ? null : tf;

        long dur;
        if (this.hasDeep) {
            dur = this.deep.getMetadata().getDurationMs();
            if (dur <= 0) {
                dur = maxDeepOffset(this.deep);
            }
            this.unit = this.deep.getMetadata().getSampleValueUnit().isEmpty()
                    ? unitForMode(this.deep.getMetadata().getMode()) : this.deep.getMetadata().getSampleValueUnit();
        } else {
            dur = Math.max(60_000L, data.getTimeWindowsCount() * 60_000L);
            this.unit = unitForMode(classNameOfMode(data.getMetadata().getSamplerMode()));
        }
        this.bytesUnit = "bytes".equals(this.unit);
        String modeName = this.hasDeep
                ? this.deep.getMetadata().getMode()
                : classNameOfMode(data.getMetadata().getSamplerMode());
        this.executionMode = "execution".equalsIgnoreCase(modeName);
        this.durationMs = Math.max(1, dur);
        this.fromMs = Math.max(0, options.getLong("from", 0));
        long requestedTo = options.getLong("to", -1);
        this.toMs = requestedTo > 0 ? requestedTo : this.durationMs;
    }

    static ProfileReport load(Path file, CliOptions options) {
        try {
            byte[] bytes = Files.readAllBytes(file);
            SamplerData data = SamplerData.parseFrom(bytes);
            return new ProfileReport(file, data, options);
        } catch (IOException e) {
            throw new CliException("failed to read profile " + file + ": " + e.getMessage());
        }
    }

    private static long maxDeepOffset(DeepProfileData deep) {
        long max = 0;
        for (SparkDeepProtos.Tick t : deep.getTicksList()) {
            max = Math.max(max, t.getStartOffsetMs());
        }
        for (SparkDeepProtos.SampleBucket b : deep.getSampleBucketsList()) {
            max = Math.max(max, b.getOffsetMs());
        }
        for (SparkDeepProtos.WorldSample w : deep.getWorldSamplesList()) {
            max = Math.max(max, w.getOffsetMs());
        }
        for (SparkDeepProtos.SlowTick s : deep.getSlowTicksList()) {
            max = Math.max(max, s.getOffsetMs());
        }
        for (SparkDeepProtos.SpikeCapture s : deep.getSpikesList()) {
            max = Math.max(max, s.getOffsetMs());
        }
        return max + 1;
    }

    private static String unitForMode(String mode) {
        if ("allocation".equalsIgnoreCase(mode)) {
            return "bytes";
        }
        if ("lock".equalsIgnoreCase(mode)) {
            return "ns";
        }
        return "us";
    }

    private static String classNameOfMode(SparkSamplerProtos.SamplerMetadata.SamplerMode mode) {
        if (mode == SparkSamplerProtos.SamplerMetadata.SamplerMode.ALLOCATION) {
            return "allocation";
        }
        if (mode == SparkSamplerProtos.SamplerMetadata.SamplerMode.LOCK) {
            return "lock";
        }
        return "execution";
    }

    // ---------------------------------------------------------------------
    // Summary JSON
    // ---------------------------------------------------------------------

    JsonObject buildSummaryObject() {
        JsonObject root = new JsonObject();
        root.addProperty("schema", "spark-deep-summary/1");
        root.addProperty("deep", this.hasDeep);
        root.add("profile", profileInfo());
        if (!this.hasDeep) {
            root.add("overall", buildClassicOverall());
            root.add("windows", buildClassicWindows());
            return root;
        }
        root.add("overall", buildDeepOverall());
        root.add("windows", buildDeepWindows());
        root.add("gc_events", gcEventsJson(this.fromMs, this.toMs));
        root.add("markers", markersJson());
        root.add("slow_ticks", slowTicksJson(this.fromMs, this.toMs));
        root.add("spikes", spikesJson(this.fromMs, this.toMs));
        root.add("triggers", triggersJson());
        root.add("timeline_counts", timelineCounts(this.fromMs, this.toMs));
        return root;
    }

    String buildSummaryJson() {
        return GSON.toJson(buildSummaryObject());
    }

    private JsonObject profileInfo() {
        JsonObject out = new JsonObject();
        out.addProperty("file", this.file.toString());
        SparkSamplerProtos.SamplerMetadata meta = this.data.getMetadata();
        out.addProperty("raw_spark_version", meta.getPlatformMetadata().getSparkVersion());
        out.addProperty("raw_platform", meta.getPlatformMetadata().getName());
        out.addProperty("raw_platform_version", meta.getPlatformMetadata().getVersion());
        out.addProperty("raw_minecraft_version", meta.getPlatformMetadata().getMinecraftVersion());
        out.addProperty("raw_start_time", meta.getStartTime());
        out.addProperty("raw_end_time", meta.getEndTime());
        out.addProperty("raw_interval", meta.getInterval());
        out.addProperty("raw_sampler_mode", meta.getSamplerMode().name());
        out.addProperty("raw_sampler_engine", meta.getSamplerEngine().name());
        out.addProperty("raw_sampler_engine_version", meta.getSamplerEngineVersion());
        out.addProperty("raw_comment", meta.getComment());
        if (meta.hasCreator()) {
            JsonObject creator = new JsonObject();
            creator.addProperty("type", meta.getCreator().getType().name());
            creator.addProperty("name", meta.getCreator().getName());
            out.add("creator", creator);
        }
        JsonObject sources = new JsonObject();
        for (Map.Entry<String, SparkProtos.PluginOrModMetadata> e : meta.getSourcesMap().entrySet()) {
            JsonObject p = new JsonObject();
            p.addProperty("name", e.getValue().getName());
            p.addProperty("version", e.getValue().getVersion());
            p.addProperty("author", e.getValue().getAuthor());
            sources.add(e.getKey(), p);
        }
        out.add("plugins", sources);
        out.addProperty("deep", this.hasDeep);
        out.addProperty("value_unit", this.bytesUnit ? "bytes" : "ms");
        out.addProperty("sample_value_unit", this.unit);
        if (!this.hasDeep) {
            return out;
        }

        SparkDeepProtos.DeepMetadata dm = this.deep.getMetadata();
        out.addProperty("source", dm.getSource());
        out.addProperty("launch_reason", dm.getLaunchReason());
        out.addProperty("spark_version", dm.getSparkVersion());
        out.addProperty("platform", dm.getPlatformName());
        out.addProperty("platform_version", dm.getPlatformVersion());
        out.addProperty("minecraft_version", dm.getMinecraftVersion());
        out.addProperty("mode", dm.getMode());
        out.addProperty("event", dm.getEvent());
        out.addProperty("engine", dm.getEngine());
        out.addProperty("engine_version", dm.getEngineVersion());
        out.addProperty("sampling_interval", dm.getSamplingInterval());
        out.addProperty("sampling_interval_unit", dm.getSamplingIntervalUnit());
        out.addProperty("thread_dumper_type", dm.getThreadDumperType());
        out.add("thread_include", strings(dm.getThreadIncludeList()));
        out.add("thread_exclude", strings(dm.getThreadExcludeList()));
        out.addProperty("thread_grouper", dm.getThreadGrouper());
        out.addProperty("background", dm.getBackground());
        out.addProperty("ignore_sleeping", dm.getIgnoreSleeping());
        out.addProperty("allocation_live_only", dm.getAllocationLiveOnly());
        out.addProperty("only_ticks_over", dm.getOnlyTicksOver());
        out.addProperty("deep_enabled", dm.getDeepEnabled());
        out.addProperty("slow_tick_threshold_ms", dm.getSlowTickThresholdMs());
        out.addProperty("spike_threshold_ms", dm.getSpikeThresholdMs());
        out.addProperty("spike_preroll_ticks", dm.getSpikePrerollTicks());
        out.addProperty("spike_burst_enabled", dm.getSpikeBurstEnabled());
        out.addProperty("spike_burst_duration_ms", dm.getSpikeBurstDurationMs());
        out.addProperty("spike_burst_interval_ms", dm.getSpikeBurstIntervalMs());
        out.addProperty("resolution_ms", dm.getDeepResolutionMs());
        out.addProperty("start_wall_time_ms", dm.getStartWallTimeMs());
        out.addProperty("start_wall_time", Instant.ofEpochMilli(dm.getStartWallTimeMs()).toString());
        out.addProperty("duration_ms", dm.getDurationMs());
        out.addProperty("config_hash", dm.getConfigHash());
        out.add("config_hashes", stringMapToJson(dm.getConfigHashesMap()));
        out.add("runtime", stringMapToJson(dm.getRuntimeMap()));
        out.add("server_settings", stringMapToJson(dm.getServerSettingsMap()));
        out.add("parameters", stringMapToJson(dm.getParametersMap()));
        out.add("initial_world", worldsJson(dm.getInitialWorldList()));
        out.add("final_world", worldsJson(dm.getFinalWorldList()));
        if (this.deep.hasAutoCapture()) {
            JsonObject ac = new JsonObject();
            ac.addProperty("auto_triggered", this.deep.getAutoCapture().getAutoTriggered());
            ac.addProperty("trigger_reason", this.deep.getAutoCapture().getTriggerReason());
            ac.addProperty("trigger_offset_ms", this.deep.getAutoCapture().getTriggerOffsetMs());
            ac.addProperty("post_seconds", this.deep.getAutoCapture().getPostSeconds());
            ac.add("trigger_details", stringMapToJson(this.deep.getAutoCapture().getTriggerDetailsMap()));
            out.add("auto_capture", ac);
        }
        SparkDeepProtos.ProfilerOverhead oh = this.deep.getOverhead();
        JsonObject ohj = new JsonObject();
        ohj.addProperty("hook_total_ms", round3(oh.getHookTotalMs()));
        ohj.addProperty("hook_wait_max_ms", round3(oh.getHookWaitMaxMs()));
        ohj.addProperty("slow_ticks_dropped", oh.getSlowTicksDropped());
        ohj.addProperty("slow_queue_overflows", oh.getSlowQueueOverflows());
        ohj.addProperty("slow_queue_max_ms", round3(oh.getSlowQueueMaxMs()));
        ohj.addProperty("hook_max_ms", round3(oh.getHookMaxMs()));
        if (oh.getTickHookCount() > 0) {
            ohj.addProperty("tick_hook_count", oh.getTickHookCount());
            ohj.addProperty("tick_hook_ge_1ms", oh.getTickHookGe1Ms());
            ohj.addProperty("tick_hook_p99_upper_ms", oh.getTickHookP99UpperMs());
            ohj.addProperty("world_snapshot_count", oh.getWorldSnapshotCount());
            ohj.addProperty("world_snapshot_max_ms", round3(oh.getWorldSnapshotMaxMs()));
            ohj.addProperty("world_snapshot_total_ms", round3(oh.getWorldSnapshotTotalMs()));
        }
        ohj.addProperty("world_hook_total_ms", round3(oh.getWorldHookTotalMs()));
        ohj.addProperty("gc_hook_total_ms", round3(oh.getGcHookTotalMs()));
        ohj.addProperty("raw_samples", oh.getRawSamples());
        ohj.addProperty("samples_recorded", oh.getSamplesRecorded());
        ohj.addProperty("samples_dropped", oh.getSamplesDropped());
        ohj.addProperty("slow_tick_stacks_dropped", oh.getSlowTickStacksDropped());
        ohj.addProperty("events_recorded", oh.getEventsRecorded());
        ohj.addProperty("events_dropped", oh.getEventsDropped());
        ohj.addProperty("spike_bursts_started", oh.getSpikeBurstsStarted());
        ohj.addProperty("spike_bursts_skipped", oh.getSpikeBurstsSkipped());
        ohj.addProperty("spike_burst_samples", oh.getSpikeBurstSamples());
        ohj.addProperty("parse_duration_ms", round3(oh.getParseDurationMs()));
        ohj.addProperty("export_duration_ms", round3(oh.getExportDurationMs()));
        ohj.addProperty("jvm_events_recorded", oh.getJvmEventsRecorded());
        ohj.addProperty("ring_buffer_capacity", oh.getRingBufferCapacity());
        out.add("overhead", ohj);
        return out;
    }

    private JsonObject buildDeepOverall() {
        DeepAnalysis.WindowAnalysis analysis = DeepAnalysis.analyzeWindow(this.deep, this.fromMs, this.toMs, this.rootFilter, this.threadFilter);
        JsonObject overall = new JsonObject();
        overall.addProperty("from_ms", this.fromMs);
        overall.addProperty("to_ms", this.toMs);
        overall.addProperty("value_unit", this.bytesUnit ? "bytes" : "ms");
        overall.add("samples", samplesJson(analysis, this.toMs - this.fromMs));
        overall.add("ticks", ticksSummaryJson(this.fromMs, this.toMs));
        overall.add("gc", gcSummaryJson(this.fromMs, this.toMs));
        overall.add("world", worldSummaryJson(this.fromMs, this.toMs));
        overall.add("allocation", allocationSummaryJson(this.fromMs, this.toMs));
        overall.add("thread_states", threadStatesJson(analysis, this.toMs - this.fromMs));
        overall.add("plugins", pluginsJson(analysis));
        overall.add("scheduled_tasks", tasksJson(analysis));
        overall.add("top_self", topFramesJson(analysis.selfByFrame));
        overall.add("top_inclusive", topFramesJson(analysis.inclusiveByFrame));
        overall.addProperty("slow_tick_count", countSlowTicks(this.fromMs, this.toMs));
        overall.addProperty("spike_count", countSpikes(this.fromMs, this.toMs));
        overall.addProperty("marker_count", countMarkers());
        overall.add("jvm", jvmSummaryJson());
        overall.add("locks", locksJson());
        overall.add("native", nativeOverallJson());
        overall.add("allocation_classes", allocationClassesJson());
        overall.add("gc_collector_totals", gcCollectorTotalsJson());
        return overall;
    }

    private JsonArray buildDeepWindows() {
        JsonArray windows = new JsonArray();
        long windowMs = this.windowSeconds * 1000L;
        long start = this.fromMs;
        int index = 0;
        while (start < this.toMs) {
            long end = Math.min(this.toMs, start + windowMs);
            JsonObject w = new JsonObject();
            w.addProperty("index", index);
            w.addProperty("start_ms", start);
            w.addProperty("end_ms", end);
            w.addProperty("value_unit", this.bytesUnit ? "bytes" : "ms");
            DeepAnalysis.WindowAnalysis analysis = DeepAnalysis.analyzeWindow(this.deep, start, end, this.rootFilter, this.threadFilter);
            w.add("samples", samplesJson(analysis, end - start));
            w.add("ticks", ticksSummaryJson(start, end));
            w.add("gc", gcSummaryJson(start, end));
            w.add("world", worldSummaryJson(start, end));
            w.add("allocation", allocationSummaryJson(start, end));
            w.add("thread_states", threadStatesJson(analysis, end - start));
            w.add("plugins", pluginsJson(analysis));
            w.add("scheduled_tasks", tasksJson(analysis));
            w.add("top_self", topFramesJson(analysis.selfByFrame));
            w.add("top_inclusive", topFramesJson(analysis.inclusiveByFrame));
            windows.add(w);
            index++;
            start = end;
        }
        return windows;
    }

    private JsonObject samplesJson(DeepAnalysis.WindowAnalysis analysis, long spanMs) {
        JsonObject out = new JsonObject();
        double value = analysis.toMillis(analysis.totalValue);
        out.addProperty("value", round3(value));
        out.addProperty("unit", this.bytesUnit ? "bytes" : "ms");
        out.addProperty("entries", analysis.entries);
        out.addProperty("sample_events", analysis.sampleEvents);
        out.addProperty("span_ms", spanMs);
        return out;
    }

    private JsonArray topFramesJson(Map<String, Double> map) {
        List<Map.Entry<String, Double>> entries = new ArrayList<>(map.entrySet());
        entries.sort((a, b) -> Double.compare(b.getValue(), a.getValue()));
        JsonArray arr = new JsonArray();
        int n = Math.min(this.topN, entries.size());
        for (int i = 0; i < n; i++) {
            Map.Entry<String, Double> e = entries.get(i);
            JsonObject o = new JsonObject();
            o.addProperty("frame", e.getKey());
            o.addProperty("value", round3(convertValue(e.getValue())));
            arr.add(o);
        }
        return arr;
    }

    private JsonArray pluginsJson(DeepAnalysis.WindowAnalysis analysis) {
        Set<String> sources = new LinkedHashSet<>();
        sources.addAll(analysis.selfBySource.keySet());
        sources.addAll(analysis.ownerBySource.keySet());
        List<JsonObject> list = new ArrayList<>();
        for (String source : sources) {
            double self = convertValue(analysis.selfBySource.getOrDefault(source, 0.0d));
            double owner = convertValue(analysis.ownerBySource.getOrDefault(source, 0.0d));
            JsonObject o = new JsonObject();
            o.addProperty("source", source);
            o.addProperty("self", round3(self));
            o.addProperty("owner", round3(owner));
            list.add(o);
        }
        list.sort((a, b) -> Double.compare(b.get("owner").getAsDouble(), a.get("owner").getAsDouble()));
        JsonArray arr = new JsonArray();
        for (int i = 0; i < Math.min(this.topN, list.size()); i++) {
            arr.add(list.get(i));
        }
        return arr;
    }

    private JsonArray tasksJson(DeepAnalysis.WindowAnalysis analysis) {
        List<JsonObject> list = new ArrayList<>();
        for (Map.Entry<String, Double> e : analysis.taskValue.entrySet()) {
            String[] parts = e.getKey().split("\0", 2);
            JsonObject o = new JsonObject();
            o.addProperty("task_class", parts[0]);
            o.addProperty("source", parts.length > 1 ? parts[1] : "Unknown");
            o.addProperty("time", round3(convertValue(e.getValue())));
            o.addProperty("samples", analysis.taskSamples.getOrDefault(e.getKey(), 0L));
            list.add(o);
        }
        list.sort((a, b) -> Double.compare(b.get("time").getAsDouble(), a.get("time").getAsDouble()));
        JsonArray arr = new JsonArray();
        for (int i = 0; i < Math.min(this.topN, list.size()); i++) {
            arr.add(list.get(i));
        }
        return arr;
    }

    private JsonObject threadStatesJson(DeepAnalysis.WindowAnalysis analysis, long spanMs) {
        JsonObject out = new JsonObject();
        if (!this.executionMode) {
            out.addProperty("applicable", false);
            out.addProperty("reason", "thread state attribution applies only to execution profiles");
            return out;
        }
        out.addProperty("applicable", true);
        JsonObject states = new JsonObject();
        double total = 0;
        double active = 0;
        for (Map.Entry<String, Double> e : analysis.valueByState.entrySet()) {
            double ms = convertValue(e.getValue());
            states.addProperty(e.getKey(), round3(ms));
            total += ms;
            if (e.getKey().startsWith("RUNNABLE") || e.getKey().startsWith("CPU")) {
                active += ms;
            }
        }
        out.add("states", states);
        out.addProperty("total", round3(total));
        out.addProperty("active", round3(active));
        out.addProperty("active_cores", spanMs > 0 ? round3(active / spanMs) : 0.0d);
        out.addProperty("wall_cores", spanMs > 0 ? round3(total / spanMs) : 0.0d);
        JsonObject groups = new JsonObject();
        List<Map.Entry<String, Double>> groupEntries = new ArrayList<>(analysis.valueByThreadGroup.entrySet());
        groupEntries.sort((a, b) -> Double.compare(b.getValue(), a.getValue()));
        for (int i = 0; i < Math.min(this.topN, groupEntries.size()); i++) {
            Map.Entry<String, Double> e = groupEntries.get(i);
            groups.addProperty(e.getKey(), round3(convertValue(e.getValue())));
        }
        out.add("by_thread_group", groups);
        JsonObject threads = new JsonObject();
        List<Map.Entry<String, Double>> threadEntries = new ArrayList<>(analysis.valueByThread.entrySet());
        threadEntries.sort((a, b) -> Double.compare(b.getValue(), a.getValue()));
        for (int i = 0; i < Math.min(this.topN, threadEntries.size()); i++) {
            Map.Entry<String, Double> e = threadEntries.get(i);
            threads.addProperty(e.getKey(), round3(convertValue(e.getValue())));
        }
        out.add("by_thread", threads);
        return out;
    }

    private JsonObject ticksSummaryJson(long from, long to) {
        List<SparkDeepProtos.Tick> ticks = new ArrayList<>();
        int slowThreshold = this.deep.getMetadata().getSlowTickThresholdMs();
        for (SparkDeepProtos.Tick tick : this.deep.getTicksList()) {
            if (tick.getStartOffsetMs() >= from && tick.getStartOffsetMs() < to) {
                ticks.add(tick);
            }
        }
        JsonObject out = new JsonObject();
        out.addProperty("count", ticks.size());
        out.addProperty("slow_threshold_ms", slowThreshold);
        if (ticks.isEmpty()) {
            return out;
        }
        double[] durations = new double[ticks.size()];
        double total = 0, max = 0, min = Double.MAX_VALUE;
        int slow = 0, o25 = 0, o50 = 0, o100 = 0, o200 = 0, o500 = 0;
        for (int i = 0; i < ticks.size(); i++) {
            double d = ticks.get(i).getDurationMs();
            durations[i] = d;
            total += d;
            max = Math.max(max, d);
            min = Math.min(min, d);
            if (d >= slowThreshold) slow++;
            if (d >= 25) o25++;
            if (d >= 50) o50++;
            if (d >= 100) o100++;
            if (d >= 200) o200++;
            if (d >= 500) o500++;
        }
        java.util.Arrays.sort(durations);
        out.addProperty("min_ms", round3(min));
        out.addProperty("mean_ms", round3(total / durations.length));
        out.addProperty("p50_ms", round3(percentile(durations, 0.50)));
        out.addProperty("p95_ms", round3(percentile(durations, 0.95)));
        out.addProperty("p99_ms", round3(percentile(durations, 0.99)));
        out.addProperty("p99_9_ms", round3(percentile(durations, 0.999)));
        out.addProperty("max_ms", round3(max));
        out.addProperty("total_ms", round3(total));
        out.addProperty("slow_count", slow);
        out.addProperty("over_25ms", o25);
        out.addProperty("over_50ms", o50);
        out.addProperty("over_100ms", o100);
        out.addProperty("over_200ms", o200);
        out.addProperty("over_500ms", o500);
        return out;
    }

    private static double percentile(double[] sorted, double p) {
        double rank = p * (sorted.length - 1);
        int lo = (int) Math.floor(rank);
        int hi = (int) Math.ceil(rank);
        if (lo == hi) return sorted[lo];
        double f = rank - lo;
        return sorted[lo] * (1 - f) + sorted[hi] * f;
    }

    private JsonObject gcSummaryJson(long from, long to) {
        int count = 0, concurrent = 0;
        double total = 0, max = 0, maxYoung = 0, maxOld = 0;
        for (SparkDeepProtos.GcEvent g : this.deep.getGcEventsList()) {
            long start = g.getStartOffsetMs();
            if (start < from || start >= to) {
                continue;
            }
            count++;
            if (g.getConcurrent()) concurrent++;
            total += g.getDurationMs();
            max = Math.max(max, g.getDurationMs());
            String action = g.getAction().toLowerCase(Locale.ROOT);
            if (action.contains("minor")) maxYoung = Math.max(maxYoung, g.getDurationMs());
            if (action.contains("major")) maxOld = Math.max(maxOld, g.getDurationMs());
        }
        JsonObject out = new JsonObject();
        out.addProperty("count", count);
        out.addProperty("concurrent_count", concurrent);
        out.addProperty("total_ms", round3(total));
        out.addProperty("max_ms", round3(max));
        out.addProperty("max_young_ms", round3(maxYoung));
        out.addProperty("max_old_ms", round3(maxOld));
        return out;
    }

    private JsonObject gcCollectorTotalsJson() {
        Map<String, double[]> totals = new LinkedHashMap<>();
        for (SparkDeepProtos.GcEvent g : this.deep.getGcEventsList()) {
            double[] arr = totals.computeIfAbsent(g.getCollector(), k -> new double[3]);
            arr[0]++;
            arr[1] += g.getDurationMs();
            arr[2] = Math.max(arr[2], g.getDurationMs());
        }
        JsonObject out = new JsonObject();
        for (Map.Entry<String, double[]> e : totals.entrySet()) {
            JsonObject o = new JsonObject();
            o.addProperty("count", (long) e.getValue()[0]);
            o.addProperty("total_ms", round3(e.getValue()[1]));
            o.addProperty("max_ms", round3(e.getValue()[2]));
            out.add(e.getKey().isEmpty() ? "unknown" : e.getKey(), o);
        }
        return out;
    }

    private JsonArray gcEventsJson(long from, long to) {
        JsonArray arr = new JsonArray();
        for (SparkDeepProtos.GcEvent g : this.deep.getGcEventsList()) {
            if (g.getStartOffsetMs() < from || g.getStartOffsetMs() >= to) continue;
            JsonObject o = new JsonObject();
            o.addProperty("start_offset_ms", g.getStartOffsetMs());
            o.addProperty("duration_ms", round3(g.getDurationMs()));
            o.addProperty("collector", g.getCollector());
            o.addProperty("action", g.getAction());
            o.addProperty("cause", g.getCause());
            o.addProperty("heap_before_bytes", g.getHeapBefore());
            o.addProperty("heap_after_bytes", g.getHeapAfter());
            o.addProperty("concurrent", g.getConcurrent());
            JsonObject before = new JsonObject();
            for (SparkDeepProtos.MemoryPoolUsage p : g.getBeforeList()) before.addProperty(p.getName(), p.getUsed());
            JsonObject after = new JsonObject();
            for (SparkDeepProtos.MemoryPoolUsage p : g.getAfterList()) after.addProperty(p.getName(), p.getUsed());
            o.add("pools_before", before);
            o.add("pools_after", after);
            arr.add(o);
        }
        return arr;
    }

    private JsonObject worldSummaryJson(long from, long to) {
        JsonObject out = new JsonObject();
        JsonObject latest = new JsonObject();
        Map<String, long[]> deltas = new LinkedHashMap<>();
        int samples = 0;
        for (SparkDeepProtos.WorldSample s : this.deep.getWorldSamplesList()) {
            if (s.getOffsetMs() < from || s.getOffsetMs() >= to) continue;
            samples++;
            latest = new JsonObject();
            for (Map.Entry<String, SparkDeepProtos.WorldCounts> e : s.getWorldsMap().entrySet()) {
                SparkDeepProtos.WorldCounts wc = e.getValue();
                JsonObject w = new JsonObject();
                w.addProperty("players", wc.getPlayers());
                w.addProperty("entities", wc.getEntities());
                w.addProperty("tile_entities", wc.getTileEntities());
                w.addProperty("chunks", wc.getChunks());
                latest.add(e.getKey(), w);
                long[] d = deltas.computeIfAbsent(e.getKey(), k -> new long[4]);
                d[0] += wc.getChunksLoaded();
                d[1] += wc.getChunksUnloaded();
                d[2] += wc.getEntitiesSpawned();
                d[3] += wc.getEntitiesRemoved();
            }
        }
        out.addProperty("samples", samples);
        out.add("latest", latest);
        JsonObject deltaJson = new JsonObject();
        for (Map.Entry<String, long[]> e : deltas.entrySet()) {
            JsonObject d = new JsonObject();
            d.addProperty("chunks_loaded", e.getValue()[0]);
            d.addProperty("chunks_unloaded", e.getValue()[1]);
            d.addProperty("entities_spawned", e.getValue()[2]);
            d.addProperty("entities_removed", e.getValue()[3]);
            deltaJson.add(e.getKey(), d);
        }
        out.add("deltas", deltaJson);
        return out;
    }

    private JsonObject allocationSummaryJson(long from, long to) {
        JsonObject out = new JsonObject();
        if (!"allocation".equals(this.deep.getMetadata().getMode()) && this.deep.getAllocBucketsList().isEmpty()) {
            out.addProperty("bytes", 0);
            out.addProperty("count", 0);
            out.addProperty("rate_mb_per_s", 0.0d);
            return out;
        }
        long bytes = 0, count = 0;
        for (SparkDeepProtos.AllocBucket b : this.deep.getAllocBucketsList()) {
            if (b.getOffsetMs() < from || b.getOffsetMs() >= to) continue;
            bytes += b.getBytes();
            count += b.getCount();
        }
        JsonObject perThread = new JsonObject();
        for (SparkDeepProtos.AllocBucket b : this.deep.getAllocBucketsList()) {
            if (b.getOffsetMs() < from || b.getOffsetMs() >= to) continue;
            for (Map.Entry<String, Long> e : b.getThreadBytesMap().entrySet()) {
                perThread.addProperty(e.getKey(), perThread.has(e.getKey())
                        ? perThread.get(e.getKey()).getAsLong() + e.getValue() : e.getValue());
            }
        }
        out.addProperty("bytes", bytes);
        out.addProperty("count", count);
        double spanSeconds = Math.max(0.001d, (to - from) / 1000.0d);
        out.addProperty("rate_mb_per_s", round3(bytes / spanSeconds / 1_000_000.0d));
        out.add("bytes_by_thread", perThread);
        return out;
    }

    private JsonArray allocationClassesJson() {
        List<SparkDeepProtos.AllocClass> classes = new ArrayList<>(this.deep.getAllocClassesList());
        classes.sort((a, b) -> Long.compare(b.getBytes(), a.getBytes()));
        JsonArray arr = new JsonArray();
        for (int i = 0; i < Math.min(this.topN, classes.size()); i++) {
            SparkDeepProtos.AllocClass c = classes.get(i);
            JsonObject o = new JsonObject();
            o.addProperty("class_name", c.getClassName());
            o.addProperty("bytes", c.getBytes());
            o.addProperty("count", c.getCount());
            arr.add(o);
        }
        return arr;
    }

    private JsonArray markersJson() {
        JsonArray arr = new JsonArray();
        for (SparkDeepProtos.Marker m : this.deep.getMarkersList()) {
            JsonObject o = new JsonObject();
            o.addProperty("offset_ms", m.getOffsetMs());
            o.addProperty("category", m.getCategory());
            o.addProperty("label", m.getLabel());
            arr.add(o);
        }
        return arr;
    }

    private JsonArray triggersJson() {
        JsonArray arr = new JsonArray();
        for (SparkDeepProtos.TriggerRecord t : this.deep.getTriggersList()) {
            JsonObject o = new JsonObject();
            o.addProperty("offset_ms", t.getOffsetMs());
            o.addProperty("reason", t.getReason());
            o.add("details", stringMapToJson(t.getDetailsMap()));
            arr.add(o);
        }
        return arr;
    }

    private int countSlowTicks(long from, long to) {
        int n = 0;
        for (SparkDeepProtos.Tick t : this.deep.getTicksList()) {
            if (t.getSlow() && t.getStartOffsetMs() >= from && t.getStartOffsetMs() < to) n++;
        }
        return n;
    }

    private int countSpikes(long from, long to) {
        int n = 0;
        for (SparkDeepProtos.SpikeCapture s : this.deep.getSpikesList()) {
            if (s.getOffsetMs() >= from && s.getOffsetMs() < to) n++;
        }
        return n;
    }

    private int countMarkers() {
        return this.deep.getMarkersCount();
    }

    private JsonArray slowTicksJson(long from, long to) {
        JsonArray arr = new JsonArray();
        List<SparkDeepProtos.SlowTick> slow = new ArrayList<>();
        for (SparkDeepProtos.SlowTick s : this.deep.getSlowTicksList()) {
            if (s.getOffsetMs() >= from && s.getOffsetMs() < to) {
                slow.add(s);
            }
        }
        slow.sort((a, b) -> Double.compare(b.getDurationMs(), a.getDurationMs()));
        List<SparkDeepProtos.Frame> frames = this.deep.getFramesList();
        for (int i = 0; i < Math.min(100, slow.size()); i++) {
            SparkDeepProtos.SlowTick s = slow.get(i);
            JsonObject o = new JsonObject();
            o.addProperty("tick", s.getTick());
            o.addProperty("offset_ms", s.getOffsetMs());
            o.addProperty("duration_ms", round3(s.getDurationMs()));
            o.addProperty("total_samples", s.getTotalSamples());
            o.addProperty("truncated", s.getTruncated());
            JsonArray samples = new JsonArray();
            List<SparkDeepProtos.SampleEntry> entries = new ArrayList<>(s.getSamplesList());
            entries.sort((a, b) -> Double.compare(b.getValue(), a.getValue()));
            for (int j = 0; j < Math.min(5, entries.size()); j++) {
                SparkDeepProtos.SampleEntry e = entries.get(j);
                JsonObject so = new JsonObject();
                so.addProperty("thread", e.getThread());
                so.addProperty("thread_group", e.getThreadGroup());
                so.addProperty("state", e.getState());
                so.addProperty("value", round3(convertValue(e.getValue())));
                so.addProperty("count", e.getCount());
                JsonArray stack = new JsonArray();
                List<Integer> ids = e.getFramesList();
                for (int k = ids.size() - 1; k >= 0 && stack.size() < 20; k--) {
                    int id = ids.get(k);
                    if (id >= 0 && id < frames.size()) {
                        stack.add(frames.get(id).getClassName() + "." + frames.get(id).getMethodName());
                    }
                }
                so.add("stack_leaf_to_root", stack);
                samples.add(so);
            }
            o.add("top_samples", samples);
            arr.add(o);
        }
        return arr;
    }

    private JsonArray spikesJson(long from, long to) {
        JsonArray arr = new JsonArray();
        List<SparkDeepProtos.SpikeCapture> list = new ArrayList<>();
        for (SparkDeepProtos.SpikeCapture s : this.deep.getSpikesList()) {
            if (s.getOffsetMs() >= from && s.getOffsetMs() < to) list.add(s);
        }
        list.sort(Comparator.comparingLong(SparkDeepProtos.SpikeCapture::getOffsetMs));
        List<SparkDeepProtos.Frame> frames = this.deep.getFramesList();
        for (SparkDeepProtos.SpikeCapture s : list) {
            JsonObject o = new JsonObject();
            o.addProperty("index", s.getIndex());
            o.addProperty("tick", s.getTick());
            o.addProperty("offset_ms", s.getOffsetMs());
            o.addProperty("duration_ms", round3(s.getDurationMs()));
            o.addProperty("trigger", s.getTrigger());
            o.addProperty("players", s.getPlayers());
            JsonArray pre = new JsonArray();
            for (SparkDeepProtos.Tick t : s.getPreRollList()) {
                JsonObject tickObj = new JsonObject();
                tickObj.addProperty("tick", t.getTick());
                tickObj.addProperty("offset_ms", t.getStartOffsetMs());
                tickObj.addProperty("duration_ms", round3(t.getDurationMs()));
                tickObj.addProperty("slow", t.getSlow());
                pre.add(tickObj);
            }
            o.add("pre_roll", pre);
            JsonArray ctx = new JsonArray();
            for (SparkDeepProtos.TimelineEvent e : s.getContextEventsList()) {
                JsonObject eo = new JsonObject();
                eo.addProperty("offset_ms", e.getOffsetMs());
                eo.addProperty("type", e.getType());
                eo.addProperty("label", e.getLabel());
                ctx.add(eo);
            }
            o.add("context_events", ctx);
            JsonObject worlds = new JsonObject();
            for (Map.Entry<String, SparkDeepProtos.WorldCounts> e : s.getWorldCountsMap().entrySet()) {
                JsonObject w = new JsonObject();
                w.addProperty("players", e.getValue().getPlayers());
                w.addProperty("entities", e.getValue().getEntities());
                w.addProperty("chunks", e.getValue().getChunks());
                worlds.add(e.getKey(), w);
            }
            o.add("world_counts", worlds);
            if (s.hasBurst()) {
                SparkDeepProtos.SpikeBurst b = s.getBurst();
                JsonObject bo = new JsonObject();
                bo.addProperty("start_offset_ms", b.getStartOffsetMs());
                bo.addProperty("duration_ms", b.getDurationMs());
                bo.addProperty("interval_ms", b.getIntervalMs());
                bo.addProperty("sample_count", b.getSampleCount());
                bo.addProperty("complete", b.getComplete());
                JsonArray samples = new JsonArray();
                List<SparkDeepProtos.SampleEntry> entries = new ArrayList<>(b.getSamplesList());
                entries.sort((x, y) -> Double.compare(y.getValue(), x.getValue()));
                for (int j = 0; j < Math.min(10, entries.size()); j++) {
                    SparkDeepProtos.SampleEntry e = entries.get(j);
                    JsonObject so = new JsonObject();
                    so.addProperty("thread", e.getThread());
                    so.addProperty("state", e.getState());
                    so.addProperty("value", round3(convertValue(e.getValue())));
                    so.addProperty("count", e.getCount());
                    JsonArray stack = new JsonArray();
                    for (int k = e.getFramesCount() - 1; k >= 0 && stack.size() < 12; k--) {
                        int id = e.getFrames(k);
                        if (id >= 0 && id < frames.size()) {
                            stack.add(frames.get(id).getClassName() + "." + frames.get(id).getMethodName());
                        }
                    }
                    so.add("stack_leaf_to_root", stack);
                    samples.add(so);
                }
                bo.add("top_samples", samples);
                o.add("burst", bo);
            }
            arr.add(o);
        }
        return arr;
    }

    private JsonObject jvmSummaryJson() {
        JsonObject out = new JsonObject();
        SparkDeepProtos.SafepointSummary sp = this.deep.getSafepointSummary();
        JsonObject spo = new JsonObject();
        spo.addProperty("count", sp.getCount());
        spo.addProperty("total_ms", round3(sp.getTotalMs()));
        spo.addProperty("max_ms", round3(sp.getMaxMs()));
        spo.addProperty("over_10ms", sp.getOver10Ms());
        out.add("safepoints", spo);
        SparkDeepProtos.CompilationSummary cs = this.deep.getCompilationSummary();
        JsonObject cso = new JsonObject();
        cso.addProperty("count", cs.getCount());
        cso.addProperty("total_ms", round3(cs.getTotalMs()));
        cso.addProperty("max_ms", round3(cs.getMaxMs()));
        cso.addProperty("failed_count", cs.getFailedCount());
        out.add("compilations", cso);
        return out;
    }

    private JsonArray locksJson() {
        List<SparkDeepProtos.LockClass> list = new ArrayList<>(this.deep.getLockClassesList());
        list.sort((a, b) -> Double.compare(b.getDurationMs(), a.getDurationMs()));
        JsonArray arr = new JsonArray();
        for (int i = 0; i < Math.min(this.topN, list.size()); i++) {
            SparkDeepProtos.LockClass l = list.get(i);
            JsonObject o = new JsonObject();
            o.addProperty("class_name", l.getClassName());
            o.addProperty("duration_ms", round3(l.getDurationMs()));
            o.addProperty("count", l.getCount());
            arr.add(o);
        }
        return arr;
    }

    private JsonObject nativeOverallJson() {
        SparkDeepProtos.NativeSummary ns = this.deep.getNativeSummary();
        JsonObject out = new JsonObject();
        out.addProperty("samples", ns.getSamples());
        out.addProperty("value", round3(convertValue(ns.getValue())));
        JsonArray top = new JsonArray();
        for (SparkDeepProtos.NativeFrame f : ns.getTopList()) {
            JsonObject o = new JsonObject();
            o.addProperty("frame", f.getFrame());
            o.addProperty("samples", f.getSamples());
            o.addProperty("value", round3(convertValue(f.getValue())));
            top.add(o);
        }
        out.add("top", top);
        return out;
    }

    private JsonObject timelineCounts(long from, long to) {
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (SparkDeepProtos.TimelineEvent e : this.deep.getTimelineList()) {
            if (e.getOffsetMs() < from || e.getOffsetMs() >= to) continue;
            counts.merge(e.getType(), 1, Integer::sum);
        }
        JsonObject out = new JsonObject();
        for (Map.Entry<String, Integer> e : counts.entrySet()) {
            out.addProperty(e.getKey(), e.getValue());
        }
        return out;
    }

    // ---------------------------------------------------------------------
    // Timeline
    // ---------------------------------------------------------------------

    String buildTimelineText() {
        if (!this.hasDeep) {
            return "profile has no deep timeline (old spark profile)";
        }
        StringBuilder sb = new StringBuilder();
        sb.append(String.format("%-10s %-10s %-18s %s%n", "offset_ms", "dur_ms", "type", "label"));
        List<SparkDeepProtos.TimelineEvent> events = new ArrayList<>();
        for (SparkDeepProtos.TimelineEvent e : this.deep.getTimelineList()) {
            if (e.getOffsetMs() >= this.fromMs && e.getOffsetMs() < this.toMs) events.add(e);
        }
        events.sort(Comparator.comparingLong(SparkDeepProtos.TimelineEvent::getOffsetMs)
                .thenComparing(SparkDeepProtos.TimelineEvent::getType));
        for (SparkDeepProtos.TimelineEvent e : events) {
            sb.append(String.format("%-10d %-10d %-18s %s%n", e.getOffsetMs(), e.getDurationMs(), e.getType(), e.getLabel()));
        }
        return sb.toString();
    }

    String buildTimelineJson() {
        JsonObject root = new JsonObject();
        root.addProperty("schema", "spark-deep-timeline/1");
        JsonArray events = new JsonArray();
        if (this.hasDeep) {
            List<SparkDeepProtos.TimelineEvent> list = new ArrayList<>();
            for (SparkDeepProtos.TimelineEvent e : this.deep.getTimelineList()) {
                if (e.getOffsetMs() >= this.fromMs && e.getOffsetMs() < this.toMs) list.add(e);
            }
            list.sort(Comparator.comparingLong(SparkDeepProtos.TimelineEvent::getOffsetMs)
                    .thenComparing(SparkDeepProtos.TimelineEvent::getType));
            for (SparkDeepProtos.TimelineEvent e : list) {
                JsonObject o = new JsonObject();
                o.addProperty("offset_ms", e.getOffsetMs());
                o.addProperty("duration_ms", e.getDurationMs());
                o.addProperty("type", e.getType());
                o.addProperty("label", e.getLabel());
                o.add("data", stringMapToJson(e.getDataMap()));
                events.add(o);
            }
        }
        root.add("events", events);
        return GSON.toJson(root);
    }

    // ---------------------------------------------------------------------
    // Markdown summary
    // ---------------------------------------------------------------------

    String buildSummaryMarkdown() {
        JsonObject summary = buildSummaryObject();
        JsonObject profile = summary.getAsJsonObject("profile");
        JsonObject overall = summary.getAsJsonObject("overall");
        StringBuilder sb = new StringBuilder();
        sb.append("# spark deep profile summary\n\n");
        sb.append("- file: `").append(this.file).append("`\n");
        sb.append("- deep extension: ").append(this.hasDeep ? "yes" : "no (classic fallback)").append("\n");
        sb.append("- profile: ").append(str(profile, "platform", str(profile, "raw_platform", "?"))).append(" ")
                .append(str(profile, "platform_version", str(profile, "raw_platform_version", "?"))).append(" / MC ")
                .append(str(profile, "minecraft_version", str(profile, "raw_minecraft_version", "?"))).append("\n");
        sb.append("- spark: ").append(str(profile, "spark_version", str(profile, "raw_spark_version", "?")))
                .append(" (").append(str(profile, "engine", str(profile, "raw_sampler_engine", "?"))).append(" ")
                .append(str(profile, "engine_version", str(profile, "raw_sampler_engine_version", ""))).append(")\n");
        sb.append("- mode/event: ").append(str(profile, "mode", "execution")).append(" / ")
                .append(str(profile, "event", "wall")).append(", interval ")
                .append(str(profile, "sampling_interval", str(profile, "raw_interval", "?"))).append(" ")
                .append(str(profile, "sampling_interval_unit", "us")).append("\n");
        sb.append("- duration: ").append(String.format(Locale.ROOT, "%.2f s", this.durationMs / 1000.0d))
                .append(", windows: ").append(this.windowSeconds).append(" s, top: ").append(this.topN);
        if (this.rootFilter != null) sb.append(", root filter: `").append(this.rootFilter).append("`");
        if (this.threadFilter != null) sb.append(", thread filter: `").append(this.threadFilter).append("`");
        sb.append("\n");
        if (profile.has("config_hash") && !profile.get("config_hash").getAsString().isEmpty()) {
            sb.append("- config hash: `").append(profile.get("config_hash").getAsString()).append("`\n");
        }
        if (profile.has("auto_capture")) {
            JsonObject ac = profile.getAsJsonObject("auto_capture");
            sb.append("- auto capture: ").append(ac.get("trigger_reason").getAsString())
                    .append(" at ").append(ac.get("trigger_offset_ms").getAsLong()).append(" ms\n");
        }
        if (profile.has("overhead")) {
            JsonObject oh = profile.getAsJsonObject("overhead");
            sb.append("- overhead: hook total ").append(oh.get("hook_total_ms").getAsDouble())
                    .append(" ms (max ").append(oh.get("hook_max_ms").getAsDouble())
                    .append(" ms), parse ").append(oh.get("parse_duration_ms").getAsDouble())
                    .append(" ms, raw samples ").append(oh.get("raw_samples").getAsLong())
                    .append(", dropped ").append(oh.get("samples_dropped").getAsLong())
                    .append(", events ").append(oh.get("events_recorded").getAsLong()).append("\n");
        }
        sb.append("\n");

        if (overall.has("ticks") && overall.getAsJsonObject("ticks").has("p50_ms")) {
            JsonObject t = overall.getAsJsonObject("ticks");
            sb.append("## Ticks\n\n");
            sb.append(String.format(Locale.ROOT, "count %d, mean %.3f ms, p50 %.3f, p95 %.3f, p99 %.3f, p99.9 %.3f, max %.3f ms; slow(>=%dms) %d; >=50ms %d, >=100ms %d, >=200ms %d, >=500ms %d\n\n",
                    t.get("count").getAsLong(), t.get("mean_ms").getAsDouble(), t.get("p50_ms").getAsDouble(),
                    t.get("p95_ms").getAsDouble(), t.get("p99_ms").getAsDouble(), t.get("p99_9_ms").getAsDouble(),
                    t.get("max_ms").getAsDouble(), t.get("slow_threshold_ms").getAsInt(), t.get("slow_count").getAsLong(),
                    t.get("over_50ms").getAsLong(), t.get("over_100ms").getAsLong(),
                    t.get("over_200ms").getAsLong(), t.get("over_500ms").getAsLong()));
        }
        if (overall.has("gc")) {
            JsonObject g = overall.getAsJsonObject("gc");
            sb.append("## GC\n\n");
            sb.append(String.format(Locale.ROOT, "events %d, total %.1f ms, max %.1f ms, max young %.1f ms, max old %.1f ms, concurrent %d\n\n",
                    g.get("count").getAsLong(), g.get("total_ms").getAsDouble(), g.get("max_ms").getAsDouble(),
                    g.get("max_young_ms").getAsDouble(), g.get("max_old_ms").getAsDouble(), g.get("concurrent_count").getAsLong()));
        }
        if (overall.has("jvm")) {
            JsonObject jvm = overall.getAsJsonObject("jvm");
            sb.append("## JVM events (JFR)\n\n");
            if (jvm.has("safepoints")) {
                JsonObject sp = jvm.getAsJsonObject("safepoints");
                sb.append(String.format(Locale.ROOT, "- safepoints: %d events, total %.1f ms, max %.1f ms, over 10 ms: %d\n",
                        sp.get("count").getAsLong(), sp.get("total_ms").getAsDouble(),
                        sp.get("max_ms").getAsDouble(), sp.get("over_10ms").getAsLong()));
            }
            if (jvm.has("compilations")) {
                JsonObject jc = jvm.getAsJsonObject("compilations");
                sb.append(String.format(Locale.ROOT, "- JIT compilations: %d events, total %.1f ms, max %.1f ms, failed: %d\n",
                        jc.get("count").getAsLong(), jc.get("total_ms").getAsDouble(),
                        jc.get("max_ms").getAsDouble(), jc.get("failed_count").getAsLong()));
            }
            sb.append("\n");
        }
        if (overall.has("world")) {
            JsonObject w = overall.getAsJsonObject("world");
            JsonObject latest = w.has("latest") ? w.getAsJsonObject("latest") : new JsonObject();
            JsonObject deltas = w.has("deltas") ? w.getAsJsonObject("deltas") : new JsonObject();
            if (latest.size() > 0) {
                sb.append("## World trackers\n\n");
                sb.append("| world | players | entities | tile entities | chunks | spawned | removed | chunk loads | chunk unloads |\n");
                sb.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|\n");
                for (String name : latest.keySet()) {
                    JsonObject l = latest.getAsJsonObject(name);
                    JsonObject d = deltas.has(name) ? deltas.getAsJsonObject(name) : new JsonObject();
                    sb.append("| ").append(name).append(" | ").append(l.get("players").getAsLong())
                            .append(" | ").append(l.get("entities").getAsLong())
                            .append(" | ").append(l.get("tile_entities").getAsLong())
                            .append(" | ").append(l.get("chunks").getAsLong())
                            .append(" | ").append(d.has("entities_spawned") ? d.get("entities_spawned").getAsLong() : 0)
                            .append(" | ").append(d.has("entities_removed") ? d.get("entities_removed").getAsLong() : 0)
                            .append(" | ").append(d.has("chunks_loaded") ? d.get("chunks_loaded").getAsLong() : 0)
                            .append(" | ").append(d.has("chunks_unloaded") ? d.get("chunks_unloaded").getAsLong() : 0)
                            .append(" |\n");
                }
                sb.append("\n");
            }
        }
        if (overall.has("thread_states")) {
            JsonObject ts = overall.getAsJsonObject("thread_states");
            if (!ts.has("applicable") || ts.get("applicable").getAsBoolean()) {
                sb.append("## Thread states (sample attribution)\n\n");
                sb.append(String.format(Locale.ROOT, "active %.1f ms (%.3f cores), wall %.1f ms (%.3f cores), states: %s\n\n",
                        ts.get("active").getAsDouble(), ts.get("active_cores").getAsDouble(),
                        ts.get("total").getAsDouble(), ts.get("wall_cores").getAsDouble(), ts.get("states")));
            }
        }
        if (overall.has("allocation") && overall.getAsJsonObject("allocation").get("bytes").getAsLong() > 0) {
            JsonObject a = overall.getAsJsonObject("allocation");
            sb.append("## Allocation\n\n");
            sb.append(String.format(Locale.ROOT, "%.2f MB in %.0f samples, mean rate %.2f MB/s\n\n",
                    a.get("bytes").getAsLong() / 1_000_000.0d, (double) a.get("count").getAsLong(),
                    a.get("rate_mb_per_s").getAsDouble()));
            JsonArray classes = overall.getAsJsonArray("allocation_classes");
            if (classes != null && classes.size() > 0) {
                sb.append("| class | MB | count |\n|---|---:|---:|\n");
                for (int i = 0; i < Math.min(15, classes.size()); i++) {
                    JsonObject c = classes.get(i).getAsJsonObject();
                    sb.append("| `").append(c.get("class_name").getAsString()).append("` | ")
                            .append(String.format(Locale.ROOT, "%.2f", c.get("bytes").getAsLong() / 1_000_000.0d))
                            .append(" | ").append(c.get("count").getAsLong()).append(" |\n");
                }
                sb.append("\n");
            }
        }
        if (overall.has("plugins")) {
            JsonArray plugins = overall.getAsJsonArray("plugins");
            if (plugins.size() > 0) {
                sb.append("## Attribution by source\n\n");
                sb.append("| source | self | owner |\n|---|---:|---:|\n");
                for (int i = 0; i < Math.min(20, plugins.size()); i++) {
                    JsonObject p = plugins.get(i).getAsJsonObject();
                    sb.append("| ").append(p.get("source").getAsString()).append(" | ")
                            .append(p.get("self").getAsDouble()).append(" | ").append(p.get("owner").getAsDouble()).append(" |\n");
                }
                sb.append("\n");
            }
        }
        if (overall.has("top_self")) {
            JsonArray top = overall.getAsJsonArray("top_self");
            if (top.size() > 0) {
                sb.append("## Top self frames\n\n");
                sb.append("| frame | value |\n|---|---:|\n");
                for (int i = 0; i < Math.min(20, top.size()); i++) {
                    JsonObject f = top.get(i).getAsJsonObject();
                    sb.append("| `").append(f.get("frame").getAsString()).append("` | ")
                            .append(f.get("value").getAsDouble()).append(" |\n");
                }
                sb.append("\n");
            }
        }
        if (overall.has("scheduled_tasks")) {
            JsonArray tasks = overall.getAsJsonArray("scheduled_tasks");
            if (tasks.size() > 0) {
                sb.append("## Scheduler tasks\n\n");
                sb.append("| task | source | ms | samples |\n|---|---|---:|---:|\n");
                for (int i = 0; i < Math.min(20, tasks.size()); i++) {
                    JsonObject t = tasks.get(i).getAsJsonObject();
                    sb.append("| `").append(t.get("task_class").getAsString()).append("` | ")
                            .append(t.get("source").getAsString()).append(" | ")
                            .append(t.get("time").getAsDouble()).append(" | ")
                            .append(t.get("samples").getAsLong()).append(" |\n");
                }
                sb.append("\n");
            }
        }
        if (this.hasDeep) {
            JsonArray windows = summary.getAsJsonArray("windows");
            sb.append("## Windows (").append(this.windowSeconds).append(" s)\n\n");
            sb.append("| # | start | active cores | ticks p50/max | slow | GC max | alloc MB/s | top self |\n");
            sb.append("|---:|---:|---:|---|---:|---:|---:|---|\n");
            for (int i = 0; i < windows.size(); i++) {
                JsonObject w = windows.get(i).getAsJsonObject();
                JsonObject t = w.getAsJsonObject("ticks");
                JsonObject g = w.getAsJsonObject("gc");
                JsonObject a = w.getAsJsonObject("allocation");
                JsonObject ts = w.getAsJsonObject("thread_states");
                String topFrame = "";
                JsonArray top = w.getAsJsonArray("top_self");
                if (top != null && top.size() > 0) {
                    topFrame = top.get(0).getAsJsonObject().get("frame").getAsString();
                }
                sb.append("| ").append(w.get("index").getAsInt())
                        .append(" | ").append(String.format(Locale.ROOT, "%.1fs", w.get("start_ms").getAsLong() / 1000.0d))
                        .append(" | ").append(ts.has("active_cores") ? ts.get("active_cores").getAsDouble() : 0.0d)
                        .append(" | ").append(t.has("p50_ms") ? String.format(Locale.ROOT, "%.2f / %.2f", t.get("p50_ms").getAsDouble(), t.get("max_ms").getAsDouble()) : "-")
                        .append(" | ").append(t.has("slow_count") ? t.get("slow_count").getAsLong() : 0)
                        .append(" | ").append(g.get("max_ms").getAsDouble())
                        .append(" | ").append(a.get("rate_mb_per_s").getAsDouble())
                        .append(" | `").append(topFrame).append("` |\n");
            }
            sb.append("\n");
            JsonArray slow = summary.getAsJsonArray("slow_ticks");
            if (slow.size() > 0) {
                sb.append("## Slow ticks (top ").append(slow.size()).append(")\n\n");
                sb.append("| tick | offset ms | duration ms | samples | truncated |\n|---:|---:|---:|---:|---|\n");
                for (int i = 0; i < Math.min(20, slow.size()); i++) {
                    JsonObject s = slow.get(i).getAsJsonObject();
                    sb.append("| ").append(s.get("tick").getAsLong()).append(" | ")
                            .append(s.get("offset_ms").getAsLong()).append(" | ")
                            .append(s.get("duration_ms").getAsDouble()).append(" | ")
                            .append(s.get("total_samples").getAsLong()).append(" | ")
                            .append(s.get("truncated").getAsBoolean()).append(" |\n");
                }
                sb.append("\n");
            }
            JsonArray spikes = summary.getAsJsonArray("spikes");
            if (spikes.size() > 0) {
                sb.append("## Spike captures\n\n");
                sb.append("| offset ms | duration ms | trigger | burst samples | pre-roll ticks |\n|---:|---:|---|---:|---:|\n");
                for (int i = 0; i < Math.min(20, spikes.size()); i++) {
                    JsonObject s = spikes.get(i).getAsJsonObject();
                    long burstSamples = s.has("burst") ? s.getAsJsonObject("burst").get("sample_count").getAsLong() : 0;
                    sb.append("| ").append(s.get("offset_ms").getAsLong()).append(" | ")
                            .append(s.get("duration_ms").getAsDouble()).append(" | ")
                            .append(s.get("trigger").getAsString()).append(" | ")
                            .append(burstSamples).append(" | ")
                            .append(s.getAsJsonArray("pre_roll").size()).append(" |\n");
                }
                sb.append("\n");
            }
            JsonArray markers = summary.getAsJsonArray("markers");
            if (markers != null && markers.size() > 0) {
                sb.append("## Markers\n\n| offset ms | category | label |\n|---:|---|---|\n");
                for (int i = 0; i < Math.min(40, markers.size()); i++) {
                    JsonObject m = markers.get(i).getAsJsonObject();
                    sb.append("| ").append(m.get("offset_ms").getAsLong()).append(" | ")
                            .append(m.has("category") ? m.get("category").getAsString() : "").append(" | ")
                            .append(m.get("label").getAsString()).append(" |\n");
                }
                sb.append("\n");
            }
        }
        sb.append("_JSON schema: spark-deep-summary/1_\n");
        return sb.toString();
    }

    // ---------------------------------------------------------------------
    // Classic (non-deep) fallback
    // ---------------------------------------------------------------------

    private JsonObject buildClassicOverall() {
        JsonObject out = new JsonObject();
        ClassicAnalysis ca = analyzeClassic();
        out.addProperty("value_unit", this.bytesUnit ? "bytes" : "ms");
        out.add("top_self", topFramesJson(ca.selfOverall));
        out.add("top_inclusive", topFramesJson(ca.inclusiveOverall));
        out.add("plugins", classicPluginsJson(ca));
        JsonObject ts = new JsonObject();
        ts.add("states", new JsonObject());
        ts.addProperty("total", 0);
        ts.addProperty("active", 0);
        ts.addProperty("active_cores", 0);
        ts.addProperty("wall_cores", 0);
        out.add("thread_states", ts);
        out.addProperty("note", "profile has no spark-deep data; only classic tree aggregation is available (60s windows)");
        return out;
    }

    private JsonArray buildClassicWindows() {
        ClassicAnalysis ca = analyzeClassic();
        JsonArray arr = new JsonArray();
        for (int i = 0; i < ca.windowIds.size(); i++) {
            int windowId = ca.windowIds.get(i);
            JsonObject w = new JsonObject();
            w.addProperty("index", i);
            w.addProperty("window_id", windowId);
            w.addProperty("start_ms", i * 60_000L);
            w.addProperty("end_ms", (i + 1) * 60_000L);
            w.addProperty("value_unit", this.bytesUnit ? "bytes" : "ms");
            JsonObject ticks = new JsonObject();
            ticks.addProperty("count", 0);
            w.add("ticks", ticks);
            w.add("top_self", topFramesJson(ca.selfByWindow.get(windowId)));
            w.add("top_inclusive", topFramesJson(ca.inclusiveByWindow.get(windowId)));
            arr.add(w);
        }
        return arr;
    }

    private JsonArray classicPluginsJson(ClassicAnalysis ca) {
        List<JsonObject> list = new ArrayList<>();
        for (Map.Entry<String, Double> e : ca.sourceOverall.entrySet()) {
            JsonObject o = new JsonObject();
            o.addProperty("source", e.getKey());
            o.addProperty("self", round3(convertValue(e.getValue())));
            o.addProperty("owner", round3(convertValue(e.getValue())));
            list.add(o);
        }
        list.sort((a, b) -> Double.compare(b.get("owner").getAsDouble(), a.get("owner").getAsDouble()));
        JsonArray arr = new JsonArray();
        for (int i = 0; i < Math.min(this.topN, list.size()); i++) arr.add(list.get(i));
        return arr;
    }

    private ClassicAnalysis analyzeClassic() {
        ClassicAnalysis ca = new ClassicAnalysis();
        List<Integer> windowIds = this.data.getTimeWindowsList();
        ca.windowIds.addAll(windowIds);
        Map<Integer, Integer> windowIndex = new HashMap<>();
        for (int i = 0; i < windowIds.size(); i++) {
            windowIndex.put(windowIds.get(i), i);
            ca.selfByWindow.put(windowIds.get(i), new HashMap<>());
            ca.inclusiveByWindow.put(windowIds.get(i), new HashMap<>());
        }
        Map<String, String> sources = this.data.getClassSourcesMap();
        for (SparkSamplerProtos.ThreadNode thread : this.data.getThreadsList()) {
            List<SparkSamplerProtos.StackTraceNode> nodes = thread.getChildrenList();
            for (int idx : thread.getChildrenRefsList()) {
                if (idx >= 0 && idx < nodes.size()) {
                    visitClassicNode(ca, nodes, idx, sources, windowIds, new HashMap<>());
                }
            }
        }
        return ca;
    }

    private void visitClassicNode(ClassicAnalysis ca, List<SparkSamplerProtos.StackTraceNode> nodes, int idx,
                                  Map<String, String> sources, List<Integer> windowIds,
                                  Map<Integer, String> ownerHint) {
        SparkSamplerProtos.StackTraceNode node = nodes.get(idx);
        String frameKey = node.getClassName() + "." + node.getMethodName();
        String source = DeepAnalysis.classifySource(node.getClassName(), sources);
        List<Integer> refs = node.getChildrenRefsList();
        double[] childrenInclusive = new double[windowIds.size()];
        // children are processed with this node's frame as a hint for owner attribution
        Map<Integer, String> hint = new HashMap<>(ownerHint);
        if (!DeepAnalysis.isJdkSource(source)) {
            hint.put(0, source);
        }
        // We need inclusive totals of children; collect them by temporarily calling visit.
        // Since node values are per window, walk twice conceptually: first children then node self.
        List<double[]> childValues = new ArrayList<>();
        for (int ref : refs) {
            if (ref < 0 || ref >= nodes.size()) continue;
            SparkSamplerProtos.StackTraceNode child = nodes.get(ref);
            // recursively aggregate child (this also accumulates its own self/inclusive)
            visitClassicNode(ca, nodes, ref, sources, windowIds, hint);
            double[] arr = new double[windowIds.size()];
            List<Double> times = child.getTimesList();
            for (int w = 0; w < Math.min(times.size(), windowIds.size()); w++) arr[w] = times.get(w);
            childValues.add(arr);
        }
        List<Double> times = node.getTimesList();
        for (int w = 0; w < Math.min(times.size(), windowIds.size()); w++) {
            double inclusive = times.get(w);
            double childSum = 0;
            for (double[] arr : childValues) childSum += arr[w];
            double self = Math.max(0.0d, inclusive - childSum);
            int windowId = windowIds.get(w);
            ca.inclusiveOverall.merge(frameKey, inclusive, Double::sum);
            ca.selfOverall.merge(frameKey, self, Double::sum);
            ca.inclusiveByWindow.get(windowId).merge(frameKey, inclusive, Double::sum);
            ca.selfByWindow.get(windowId).merge(frameKey, self, Double::sum);
            ca.sourceOverall.merge(source, self, Double::sum);
        }
    }

    private static final class ClassicAnalysis {
        final List<Integer> windowIds = new ArrayList<>();
        final Map<String, Double> selfOverall = new HashMap<>();
        final Map<String, Double> inclusiveOverall = new HashMap<>();
        final Map<String, Double> sourceOverall = new HashMap<>();
        final Map<Integer, Map<String, Double>> selfByWindow = new HashMap<>();
        final Map<Integer, Map<String, Double>> inclusiveByWindow = new HashMap<>();
    }

    // ---------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------

    double convertValue(double raw) {
        if (this.bytesUnit) {
            return raw;
        }
        return raw * DeepAnalysis.unitScale(this.unit);
    }

    static double round3(double value) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            return 0;
        }
        return Math.round(value * 1000.0d) / 1000.0d;
    }

    static JsonArray strings(List<String> list) {
        JsonArray arr = new JsonArray();
        for (String s : list) arr.add(s);
        return arr;
    }

    static String str(JsonObject object, String key, String def) {
        return object.has(key) && !object.get(key).isJsonNull() ? object.get(key).getAsString() : def;
    }

    static JsonObject stringMapToJson(Map<String, String> map) {
        JsonObject o = new JsonObject();
        for (Map.Entry<String, String> e : map.entrySet()) {
            o.addProperty(e.getKey(), e.getValue());
        }
        return o;
    }

    JsonArray worldsJson(List<SparkDeepProtos.WorldSnapshot> snapshots) {
        JsonArray arr = new JsonArray();
        for (SparkDeepProtos.WorldSnapshot s : snapshots) {
            JsonObject o = new JsonObject();
            o.addProperty("name", s.getName());
            o.addProperty("environment", s.getEnvironment());
            o.addProperty("players", s.getPlayers());
            o.addProperty("entities", s.getEntities());
            o.addProperty("tile_entities", s.getTileEntities());
            o.addProperty("chunks", s.getChunks());
            JsonObject types = new JsonObject();
            for (Map.Entry<String, Integer> e : s.getEntityTypesMap().entrySet()) types.addProperty(e.getKey(), e.getValue());
            o.add("entity_types", types);
            o.add("player_names", strings(s.getPlayerNamesList()));
            arr.add(o);
        }
        return arr;
    }
}
