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

import me.lucko.spark.proto.SparkDeepProtos;
import me.lucko.spark.proto.SparkDeepProtos.DeepProfileData;
import me.lucko.spark.proto.SparkDeepProtos.SampleBucket;
import me.lucko.spark.proto.SparkDeepProtos.SampleEntry;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Pure analysis helpers shared by the in-server exporter and the deep CLI:
 * source classification, plugin attribution, scheduler task attribution and
 * arbitrary-window sample aggregation.
 */
public final class DeepAnalysis {

    private DeepAnalysis() {
    }

    /**
     * Classifies a frame into a plugin (using the class_sources map captured at export)
     * or a built-in group such as JDK, Minecraft, Paper, Netty.
     */
    public static String classifySource(String className, Map<String, String> sources) {
        if (className == null || className.isEmpty()) {
            return "Unknown";
        }
        if (sources != null) {
            String mapped = sources.get(className);
            if (mapped != null && !mapped.isEmpty()) {
                return mapped;
            }
        }
        if ("native".equals(className)) {
            return "Native";
        }
        if (className.startsWith("java.") || className.startsWith("javax.") || className.startsWith("jdk.") ||
                className.startsWith("sun.") || className.startsWith("com.sun.") ||
                className.startsWith("jdk.internal.") || className.startsWith("org.jetbrains.annotations.")) {
            return "JDK";
        }
        if (className.startsWith("me.lucko.spark.")) {
            return "spark";
        }
        if (className.startsWith("net.minecraft.") || className.startsWith("com.mojang.") ||
                className.startsWith("org.bukkit.craftbukkit.")) {
            return "Minecraft";
        }
        if (className.startsWith("io.papermc.") || className.startsWith("ca.spottedleaf.") ||
                className.startsWith("com.destroystokyo.")) {
            return "Paper";
        }
        if (className.startsWith("org.bukkit.")) {
            return "Bukkit";
        }
        if (className.startsWith("io.netty.")) {
            return "Netty";
        }
        if (className.startsWith("it.unimi.dsi.")) {
            return "fastutil";
        }
        if (className.startsWith("com.google.")) {
            return "Google";
        }
        if (className.startsWith("org.apache.")) {
            return "Apache";
        }
        if (className.startsWith("com.github.retrooper.packetevents.") || className.startsWith("io.github.retrooper.packetevents.") ||
                className.startsWith("com.github.retrooper.packetevents.protocol.")) {
            return "packetevents";
        }
        if (className.startsWith("com.comphenix.protocol.") || className.startsWith("com.comphenix.protocol.")) {
            return "ProtocolLib";
        }
        if (className.startsWith("net.bytebuddy.")) {
            return "ByteBuddy";
        }
        if (className.startsWith("org.objectweb.asm.")) {
            return "ASM";
        }
        if (className.startsWith("org.yaml.snakeyaml.")) {
            return "SnakeYAML";
        }
        if (className.startsWith("org.graalvm.")) {
            return "Graal";
        }
        // For unmapped classes, return a short package prefix so the rollup stays useful.
        String[] parts = className.split("\\.");
        if (parts.length >= 3) {
            return parts[0] + "." + parts[1] + "." + parts[2];
        }
        if (parts.length == 2) {
            return parts[0] + "." + parts[1];
        }
        return className;
    }

    public static boolean isJdkSource(String source) {
        return "JDK".equals(source) || "Native".equals(source) || "Unknown".equals(source);
    }

    private static boolean isSchedulerFrame(String className) {
        return className.startsWith("org.bukkit.scheduler.CraftScheduler") ||
                className.startsWith("org.bukkit.scheduler.CraftTask") ||
                className.startsWith("org.bukkit.scheduler.BukkitScheduler") ||
                className.startsWith("io.papermc.paper.threadedregions.scheduler.") ||
                className.startsWith("io.papermc.paper.threadedregions.GlobalRegionScheduler") ||
                className.startsWith("ca.spottedleaf.moonrise.patches.chunk_system.scheduling.") ||
                className.contains("GlobalRegionScheduler") ||
                className.contains("FoliaGlobalRegionScheduler");
    }

    /**
     * Aggregates one arbitrary time window of sample buckets.
     *
     * @param data the deep profile
     * @param fromMs inclusive window start offset in ms
     * @param toMs exclusive window end offset in ms
     * @param rootFilter optional case-insensitive substring that must appear in at
     *                   least one frame ("class.method") of a sample stack
     * @return the aggregated window
     */
    public static WindowAnalysis analyzeWindow(DeepProfileData data, long fromMs, long toMs, String rootFilter) {
        return analyzeWindow(data, fromMs, toMs, rootFilter, null);
    }

    public static WindowAnalysis analyzeWindow(DeepProfileData data, long fromMs, long toMs, String rootFilter, String threadFilter) {
        String unit = data.getMetadata().getSampleValueUnit();
        Map<String, String> sources = data.getClassSourcesMap();
        List<SparkDeepProtos.Frame> frames = data.getFramesList();
        String filter = rootFilter == null || rootFilter.isEmpty() ? null : rootFilter.toLowerCase(java.util.Locale.ROOT);
        String threadNeedle = threadFilter == null || threadFilter.isEmpty() ? null : threadFilter.toLowerCase(java.util.Locale.ROOT);

        WindowAnalysis result = new WindowAnalysis(unit);
        for (SampleBucket bucket : data.getSampleBucketsList()) {
            long bucketOffset = bucket.getOffsetMs();
            if (bucketOffset < fromMs || bucketOffset >= toMs) {
                continue;
            }
            for (SampleEntry entry : bucket.getSamplesList()) {
                if (threadNeedle != null && !entry.getThread().toLowerCase(java.util.Locale.ROOT).contains(threadNeedle)) {
                    continue;
                }
                List<Integer> frameIds = entry.getFramesList();
                if (frameIds.isEmpty()) {
                    continue;
                }
                String[] frameKeys = new String[frameIds.size()];
                String[] frameSources = new String[frameIds.size()];
                boolean match = filter == null;
                for (int i = 0; i < frameIds.size(); i++) {
                    int id = frameIds.get(i);
                    SparkDeepProtos.Frame frame = id >= 0 && id < frames.size() ? frames.get(id) : null;
                    String key = frame == null ? "?" : frame.getClassName() + "." + frame.getMethodName();
                    String source = frame == null ? "Unknown" : classifySource(frame.getClassName(), sources);
                    frameKeys[i] = key;
                    frameSources[i] = source;
                    if (!match && key.toLowerCase(java.util.Locale.ROOT).contains(filter)) {
                        match = true;
                    }
                }
                if (!match) {
                    continue;
                }

                double value = entry.getValue();
                long count = Math.max(1, entry.getCount());
                result.totalValue += value;
                result.entries += count;
                result.sampleEvents += entry.getCount();

                int leaf = frameIds.size() - 1;
                String selfFrame = frameKeys[leaf];
                result.selfByFrame.merge(selfFrame, value, Double::sum);

                // inclusive once per frame per stack
                Set<String> seen = result.inclusiveSeen;
                seen.clear();
                for (String key : frameKeys) {
                    if (seen.add(key)) {
                        result.inclusiveByFrame.merge(key, value, Double::sum);
                    }
                }

                String leafSource = frameSources[leaf];
                result.selfBySource.merge(leafSource, value, Double::sum);

                String owner = null;
                for (int i = leaf; i >= 0; i--) {
                    String source = frameSources[i];
                    if (!isJdkSource(source)) {
                        owner = source;
                        break;
                    }
                }
                if (owner == null) {
                    owner = leafSource;
                }
                result.ownerBySource.merge(owner, value, Double::sum);

                String state = entry.getState().isEmpty() ? "UNKNOWN" : entry.getState();
                result.valueByState.merge(state, value, Double::sum);
                result.valueByThread.merge(entry.getThread(), value, Double::sum);
                result.valueByThreadGroup.merge(entry.getThreadGroup(), value, Double::sum);

                // scheduler task attribution: first non-scheduler, non-JDK frame
                // after a scheduler boundary (root -> leaf order)
                int schedulerIndex = -1;
                for (int i = 0; i < frameKeys.length; i++) {
                    String cls = frameClass(frames, frameIds.get(i));
                    if (isSchedulerFrame(cls)) {
                        schedulerIndex = i;
                        break;
                    }
                }
                if (schedulerIndex >= 0) {
                    String taskClass = null;
                    for (int i = schedulerIndex + 1; i < frameKeys.length; i++) {
                        String cls = frameClass(frames, frameIds.get(i));
                        if (isSchedulerFrame(cls) || cls.startsWith("java.") || cls.startsWith("jdk.") ||
                                cls.startsWith("sun.") || cls.startsWith("io.papermc.paper.threadedregions.")) {
                            continue;
                        }
                        taskClass = cls;
                        break;
                    }
                    if (taskClass != null) {
                        String taskSource = classifySource(taskClass, sources);
                        String taskKey = taskClass + '\0' + taskSource;
                        result.taskValue.merge(taskKey, value, Double::sum);
                        result.taskSamples.merge(taskKey, count, Long::sum);
                    }
                }
            }
        }
        return result;
    }

    private static String frameClass(List<SparkDeepProtos.Frame> frames, int id) {
        if (id < 0 || id >= frames.size()) {
            return "";
        }
        return frames.get(id).getClassName();
    }

    /**
     * Computes overall + per-minute plugin attribution for the profile. Values are
     * milliseconds (execution/lock modes); allocation profiles return an empty list.
     */
    public static List<SparkDeepProtos.PluginStat> computePluginStats(DeepProfileData data) {
        String unit = data.getMetadata().getSampleValueUnit();
        if ("bytes".equals(unit)) {
            return Collections.emptyList();
        }
        Map<String, String> sources = data.getClassSourcesMap();
        List<SparkDeepProtos.Frame> frames = data.getFramesList();
        Map<String, PluginAcc> acc = new LinkedHashMap<>();
        WindowAnalysis all = new WindowAnalysis(unit);
        // We need per-minute windows; aggregate directly here.
        for (SampleBucket bucket : data.getSampleBucketsList()) {
            long bucketOffset = bucket.getOffsetMs();
            int window = (int) (bucketOffset / 60_000L);
            for (SampleEntry entry : bucket.getSamplesList()) {
                List<Integer> frameIds = entry.getFramesList();
                if (frameIds.isEmpty()) {
                    continue;
                }
                double value = entry.getValue() * unitScale(unit);
                int leaf = frameIds.size() - 1;
                String leafSource = sourceOf(frames, frameIds.get(leaf), sources);
                String owner = leafSource;
                for (int i = leaf; i >= 0; i--) {
                    String src = sourceOf(frames, frameIds.get(i), sources);
                    if (!isJdkSource(src)) {
                        owner = src;
                        break;
                    }
                }
                addPluginAcc(acc, leafSource, owner, value, window);
                all.totalValue += entry.getValue();
            }
        }
        List<SparkDeepProtos.PluginStat> result = new ArrayList<>(acc.size());
        for (Map.Entry<String, PluginAcc> e : acc.entrySet()) {
            PluginAcc a = e.getValue();
            SparkDeepProtos.PluginStat.Builder builder = SparkDeepProtos.PluginStat.newBuilder()
                    .setSource(e.getKey())
                    .setSelfMs(a.self)
                    .setOwnerMs(a.owner);
            for (Map.Entry<Integer, double[]> w : a.windows.entrySet()) {
                builder.addWindows(SparkDeepProtos.PluginWindow.newBuilder()
                        .setWindow(w.getKey())
                        .setSelfMs(w.getValue()[0])
                        .setOwnerMs(w.getValue()[1])
                        .build());
            }
            result.add(builder.build());
        }
        Collections.sort(result, (a, b) -> Double.compare(b.getOwnerMs(), a.getOwnerMs()));
        return result;
    }

    public static List<SparkDeepProtos.ScheduledTaskStat> computeScheduledTasks(DeepProfileData data) {
        String unit = data.getMetadata().getSampleValueUnit();
        if ("bytes".equals(unit)) {
            return Collections.emptyList();
        }
        Map<String, String> sources = data.getClassSourcesMap();
        List<SparkDeepProtos.Frame> frames = data.getFramesList();
        Map<String, TaskAcc> acc = new LinkedHashMap<>();
        for (SampleBucket bucket : data.getSampleBucketsList()) {
            for (SampleEntry entry : bucket.getSamplesList()) {
                List<Integer> frameIds = entry.getFramesList();
                if (frameIds.isEmpty()) {
                    continue;
                }
                int schedulerIndex = -1;
                for (int i = 0; i < frameIds.size(); i++) {
                    if (isSchedulerFrame(frameClass(frames, frameIds.get(i)))) {
                        schedulerIndex = i;
                        break;
                    }
                }
                if (schedulerIndex < 0) {
                    continue;
                }
                String taskClass = null;
                for (int i = schedulerIndex + 1; i < frameIds.size(); i++) {
                    String cls = frameClass(frames, frameIds.get(i));
                    if (isSchedulerFrame(cls) || cls.startsWith("java.") || cls.startsWith("jdk.") ||
                            cls.startsWith("sun.") || cls.startsWith("io.papermc.paper.threadedregions.")) {
                        continue;
                    }
                    taskClass = cls;
                    break;
                }
                if (taskClass == null) {
                    continue;
                }
                String source = classifySource(taskClass, sources);
                String key = taskClass + '\0' + source;
                TaskAcc task = acc.get(key);
                if (task == null) {
                    task = new TaskAcc(taskClass, source);
                    acc.put(key, task);
                }
                task.ms += entry.getValue() * unitScale(unit);
                task.samples += Math.max(1, entry.getCount());
            }
        }
        List<SparkDeepProtos.ScheduledTaskStat> result = new ArrayList<>(acc.size());
        for (TaskAcc task : acc.values()) {
            result.add(SparkDeepProtos.ScheduledTaskStat.newBuilder()
                    .setTaskClass(task.taskClass)
                    .setSource(task.source)
                    .setSelfMs(task.ms)
                    .setSamples((int) Math.min(Integer.MAX_VALUE, task.samples))
                    .build());
        }
        Collections.sort(result, (a, b) -> Double.compare(b.getSelfMs(), a.getSelfMs()));
        return result;
    }

    private static void addPluginAcc(Map<String, PluginAcc> acc, String selfSource, String ownerSource, double value, int window) {
        PluginAcc self = acc.get(selfSource);
        if (self == null) {
            self = new PluginAcc();
            acc.put(selfSource, self);
        }
        self.self += value;
        double[] sw = self.windows.get(window);
        if (sw == null) {
            sw = new double[2];
            self.windows.put(window, sw);
        }
        sw[0] += value;

        PluginAcc owner = acc.get(ownerSource);
        if (owner == null) {
            owner = new PluginAcc();
            acc.put(ownerSource, owner);
        }
        owner.owner += value;
        double[] ow = owner.windows.get(window);
        if (ow == null) {
            ow = new double[2];
            owner.windows.put(window, ow);
        }
        ow[1] += value;
    }

    private static String sourceOf(List<SparkDeepProtos.Frame> frames, int id, Map<String, String> sources) {
        if (id < 0 || id >= frames.size()) {
            return "Unknown";
        }
        return classifySource(frames.get(id).getClassName(), sources);
    }

    public static double unitScale(String unit) {
        if ("us".equals(unit)) {
            return 1.0d / 1000.0d; // microseconds -> milliseconds
        }
        if ("ns".equals(unit)) {
            return 1.0d / 1_000_000.0d; // nanoseconds -> milliseconds
        }
        return 1.0d;
    }

    private static final class PluginAcc {
        double self;
        double owner;
        final Map<Integer, double[]> windows = new java.util.TreeMap<>();
    }

    private static final class TaskAcc {
        final String taskClass;
        final String source;
        double ms;
        long samples;

        TaskAcc(String taskClass, String source) {
            this.taskClass = taskClass;
            this.source = source;
        }
    }

    /**
     * Aggregation result for one arbitrary window (values are in the profile's raw
     * sample unit; use {@link #unitScale(String)} to convert time units to ms).
     */
    public static final class WindowAnalysis {
        public final String unit;
        public double totalValue;
        public long entries;
        public long sampleEvents;
        public final Map<String, Double> selfByFrame = new HashMap<>();
        public final Map<String, Double> inclusiveByFrame = new HashMap<>();
        public final Map<String, Double> selfBySource = new HashMap<>();
        public final Map<String, Double> ownerBySource = new HashMap<>();
        public final Map<String, Double> valueByState = new HashMap<>();
        public final Map<String, Double> valueByThread = new HashMap<>();
        public final Map<String, Double> valueByThreadGroup = new HashMap<>();
        public final Map<String, Double> taskValue = new HashMap<>();
        public final Map<String, Long> taskSamples = new HashMap<>();
        final Set<String> inclusiveSeen = new HashSet<>();

        WindowAnalysis(String unit) {
            this.unit = unit;
        }

        public double toMillis(double value) {
            return value * unitScale(this.unit);
        }
    }
}
