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
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DeepAnalysisTest {

    @Test
    void countOnlySamplesKeepTotalsAndDetailedSnapshotsOwnNames() {
        DeepWorldSnapshot counts = DeepWorldSnapshot.counts("world", "NORMAL", 24, 315, 92, 620);
        assertEquals(24, counts.players());
        assertEquals(315, counts.entities());
        assertEquals(92, counts.tileEntities());
        assertEquals(620, counts.chunks());
        assertTrue(counts.playerNames().isEmpty());
        assertTrue(counts.entityTypes().isEmpty());
        List<String> names = new java.util.ArrayList<>();
        names.add("first");
        Map<String, Integer> types = new HashMap<>();
        types.put("minecraft:pig", 2);
        DeepWorldSnapshot detail = new DeepWorldSnapshot("world", "NORMAL", 1, 3, 0, 10, types, names);
        names.clear();
        types.clear();
        assertEquals("first", detail.playerNames().get(0));
        assertEquals(Integer.valueOf(2), detail.entityTypes().get("minecraft:pig"));
    }


    private static final int PLUGIN = 0;
    private static final int HASHMAP = 1;
    private static final int SCHEDULER = 2;
    private static final int CRAFT_TASK = 3;
    private static final int PLUGIN_TASK = 4;
    private static final int MINECRAFT = 5;

    private static SparkDeepProtos.DeepProfileData sampleData() {
        SparkDeepProtos.DeepProfileData.Builder b = SparkDeepProtos.DeepProfileData.newBuilder()
                .setFormat("spark-deep")
                .setFormatVersion(1)
                .setMetadata(SparkDeepProtos.DeepMetadata.newBuilder()
                        .setSampleValueUnit("us")
                        .setMode("execution")
                        .build());
        b.addFrames(frame("com.example.Plugin", "work"));
        b.addFrames(frame("java.util.HashMap", "get"));
        b.addFrames(frame("org.bukkit.scheduler.CraftScheduler", "mainThreadHeartbeat"));
        b.addFrames(frame("org.bukkit.scheduler.CraftTask", "run"));
        b.addFrames(frame("com.example.Task", "run"));
        b.addFrames(frame("net.minecraft.server.MinecraftServer", "runServer"));
        b.putClassSources("com.example.Plugin", "PluginX");
        b.putClassSources("com.example.Task", "PluginX");

        SparkDeepProtos.SampleBucket.Builder w0 = SparkDeepProtos.SampleBucket.newBuilder().setOffsetMs(1000);
        w0.addSamples(entry("Server thread", "Server thread", "RUNNABLE", 1000, 1, PLUGIN));
        w0.addSamples(entry("Server thread", "Server thread", "RUNNABLE", 2000, 1, PLUGIN, HASHMAP));
        w0.addSamples(entry("Server thread", "Server thread", "RUNNABLE", 3000, 1, SCHEDULER, CRAFT_TASK, PLUGIN_TASK));
        b.addSampleBuckets(w0);

        SparkDeepProtos.SampleBucket.Builder w1 = SparkDeepProtos.SampleBucket.newBuilder().setOffsetMs(61000);
        w1.addSamples(entry("Server thread", "Server thread", "RUNNABLE", 4000, 1, PLUGIN));
        b.addSampleBuckets(w1);
        return b.build();
    }

    private static SparkDeepProtos.Frame frame(String cls, String method) {
        return SparkDeepProtos.Frame.newBuilder().setClassName(cls).setMethodName(method).setMethodDesc("()V").build();
    }

    private static SparkDeepProtos.SampleEntry entry(String thread, String group, String state, double value, int count, int... frames) {
        SparkDeepProtos.SampleEntry.Builder b = SparkDeepProtos.SampleEntry.newBuilder()
                .setThread(thread).setThreadGroup(group).setState(state).setValue(value).setCount(count);
        for (int f : frames) b.addFrames(f);
        return b.build();
    }

    @Test
    public void testClassifySource() {
        Map<String, String> sources = new HashMap<>();
        sources.put("com.example.Plugin", "PluginX");
        assertEquals("PluginX", DeepAnalysis.classifySource("com.example.Plugin", sources));
        assertEquals("JDK", DeepAnalysis.classifySource("java.util.HashMap", sources));
        assertEquals("Minecraft", DeepAnalysis.classifySource("net.minecraft.server.MinecraftServer", sources));
        assertEquals("Paper", DeepAnalysis.classifySource("io.papermc.paper.SomeClass", sources));
        assertEquals("Netty", DeepAnalysis.classifySource("io.netty.channel.Channel", sources));
        assertEquals("spark", DeepAnalysis.classifySource("me.lucko.spark.common.sampler.deep.DeepAnalysis", sources));
        assertTrue(DeepAnalysis.isJdkSource("JDK"));
        assertFalse(DeepAnalysis.isJdkSource("PluginX"));
    }

    @Test
    public void testWindowAggregationAndAttribution() {
        SparkDeepProtos.DeepProfileData data = sampleData();
        DeepAnalysis.WindowAnalysis analysis = DeepAnalysis.analyzeWindow(data, 0, 60000, null);
        assertEquals(6000.0d, analysis.totalValue, 0.001d);
        assertEquals(3.0d, analysis.toMillis(analysis.selfByFrame.get("com.example.Task.run")), 0.001d);
        assertEquals(1.0d, analysis.toMillis(analysis.selfByFrame.get("com.example.Plugin.work")), 0.001d);
        assertEquals(2.0d, analysis.toMillis(analysis.selfByFrame.get("java.util.HashMap.get")), 0.001d);
        // inclusive for Plugin.work = direct entry (1000) + plugin->HashMap stack (2000)
        assertEquals(3.0d, analysis.toMillis(analysis.inclusiveByFrame.get("com.example.Plugin.work")), 0.001d);

        // leaf source vs nearest non-JDK owner
        assertEquals(2.0d, analysis.toMillis(analysis.selfBySource.get("JDK")), 0.001d);
        assertEquals(4.0d, analysis.toMillis(analysis.selfBySource.get("PluginX")), 0.001d);
        assertEquals(6.0d, analysis.toMillis(analysis.ownerBySource.get("PluginX")), 0.001d);
        assertEquals(0.0d, analysis.ownerBySource.getOrDefault("JDK", 0.0d), 0.001d);

        // scheduler task attribution
        String taskKey = "com.example.Task\u0000PluginX";
        assertEquals(3.0d, analysis.toMillis(analysis.taskValue.get(taskKey)), 0.001d);
        assertEquals(1L, analysis.taskSamples.get(taskKey).longValue());

        // thread state
        assertEquals(6.0d, analysis.toMillis(analysis.valueByState.get("RUNNABLE")), 0.001d);
        assertEquals(6.0d, analysis.toMillis(analysis.valueByThread.get("Server thread")), 0.001d);
        assertEquals(6.0d, analysis.toMillis(analysis.valueByThreadGroup.get("Server thread")), 0.001d);

        // second window
        DeepAnalysis.WindowAnalysis second = DeepAnalysis.analyzeWindow(data, 60000, 120000, null);
        assertEquals(4000.0d, second.totalValue, 0.001d);
    }

    @Test
    public void testRootAndThreadFilters() {
        SparkDeepProtos.DeepProfileData data = sampleData();
        DeepAnalysis.WindowAnalysis root = DeepAnalysis.analyzeWindow(data, 0, 120000, ".Plugin");
        assertEquals(7000.0d, root.totalValue, 0.001d); // window 0 plugin stacks + window 1 plugin entry
        DeepAnalysis.WindowAnalysis scheduler = DeepAnalysis.analyzeWindow(data, 0, 120000, "CraftScheduler");
        assertEquals(3000.0d, scheduler.totalValue, 0.001d);
        DeepAnalysis.WindowAnalysis none = DeepAnalysis.analyzeWindow(data, 0, 120000, "does-not-exist");
        assertEquals(0.0d, none.totalValue, 0.001d);
        DeepAnalysis.WindowAnalysis thread = DeepAnalysis.analyzeWindow(data, 0, 120000, null, "Netty");
        assertEquals(0.0d, thread.totalValue, 0.001d);
        DeepAnalysis.WindowAnalysis server = DeepAnalysis.analyzeWindow(data, 0, 120000, null, "server");
        assertEquals(10000.0d, server.totalValue, 0.001d);
    }

    @Test
    public void testPluginStatsAndScheduledTasks() {
        SparkDeepProtos.DeepProfileData data = sampleData();
        List<SparkDeepProtos.PluginStat> stats = DeepAnalysis.computePluginStats(data);
        SparkDeepProtos.PluginStat plugin = null;
        for (SparkDeepProtos.PluginStat s : stats) {
            if (s.getSource().equals("PluginX")) plugin = s;
        }
        assertEquals(8.0d, plugin.getSelfMs(), 0.001d);
        assertEquals(10.0d, plugin.getOwnerMs(), 0.001d);
        assertEquals(2, plugin.getWindowsCount());
        assertEquals(0, plugin.getWindows(0).getWindow());
        assertEquals(1, plugin.getWindows(1).getWindow());
        assertEquals(4.0d, plugin.getWindows(0).getSelfMs(), 0.001d);
        assertEquals(4.0d, plugin.getWindows(1).getSelfMs(), 0.001d);

        List<SparkDeepProtos.ScheduledTaskStat> tasks = DeepAnalysis.computeScheduledTasks(data);
        assertEquals(1, tasks.size());
        assertEquals("com.example.Task", tasks.get(0).getTaskClass());
        assertEquals("PluginX", tasks.get(0).getSource());
        assertEquals(3.0d, tasks.get(0).getSelfMs(), 0.001d);
    }
}
