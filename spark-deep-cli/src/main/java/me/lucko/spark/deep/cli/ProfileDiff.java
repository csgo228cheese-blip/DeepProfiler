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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Side-by-side comparison of two spark profiles.
 */
final class ProfileDiff {
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().serializeNulls().create();

    private final ProfileReport reportA;
    private final ProfileReport reportB;
    private final JsonObject summaryA;
    private final JsonObject summaryB;
    private final CliOptions options;

    ProfileDiff(ProfileReport reportA, ProfileReport reportB, CliOptions options) {
        this.reportA = reportA;
        this.reportB = reportB;
        this.options = options;
        this.summaryA = reportA.buildSummaryObject();
        this.summaryB = reportB.buildSummaryObject();
    }

    String buildJson() {
        return GSON.toJson(buildObject());
    }

    private JsonObject buildObject() {
        JsonObject root = new JsonObject();
        root.addProperty("schema", "spark-deep-diff/1");
        JsonObject profiles = new JsonObject();
        profiles.add("a", this.summaryA.getAsJsonObject("profile"));
        profiles.add("b", this.summaryB.getAsJsonObject("profile"));
        profiles.add("metadata_changes", metadataChanges());
        root.add("profiles", profiles);

        JsonObject overall = new JsonObject();
        JsonObject oa = this.summaryA.getAsJsonObject("overall");
        JsonObject ob = this.summaryB.getAsJsonObject("overall");
        overall.add("a", overallMetrics(oa));
        overall.add("b", overallMetrics(ob));
        overall.add("delta", deltaMetrics(overallMetrics(oa), overallMetrics(ob)));
        overall.add("frames_self", frameDiff(oa.getAsJsonArray("top_self"), ob.getAsJsonArray("top_self")));
        overall.add("frames_inclusive", frameDiff(oa.getAsJsonArray("top_inclusive"), ob.getAsJsonArray("top_inclusive")));
        overall.add("plugins", pluginDiff(oa.getAsJsonArray("plugins"), ob.getAsJsonArray("plugins")));
        overall.add("scheduled_tasks", taskDiff(oa.getAsJsonArray("scheduled_tasks"), ob.getAsJsonArray("scheduled_tasks")));
        overall.add("thread_states", stateDiff(oa, ob));
        overall.add("allocation_classes", allocClassDiff(oa.getAsJsonArray("allocation_classes"), ob.getAsJsonArray("allocation_classes")));
        overall.add("gc_collectors", gcCollectorDiff(oa, ob));
        root.add("overall", overall);

        JsonArray windows = new JsonArray();
        JsonArray wa = this.summaryA.getAsJsonArray("windows");
        JsonArray wb = this.summaryB.getAsJsonArray("windows");
        int count = Math.max(wa == null ? 0 : wa.size(), wb == null ? 0 : wb.size());
        for (int i = 0; i < count; i++) {
            JsonObject w = new JsonObject();
            w.addProperty("index", i);
            JsonObject a = wa != null && i < wa.size() ? wa.get(i).getAsJsonObject() : null;
            JsonObject b = wb != null && i < wb.size() ? wb.get(i).getAsJsonObject() : null;
            w.addProperty("start_ms", a != null ? a.get("start_ms").getAsLong() : (b != null ? b.get("start_ms").getAsLong() : i * 60000L));
            JsonObject ma = windowMetrics(a);
            JsonObject mb = windowMetrics(b);
            w.add("a", ma);
            w.add("b", mb);
            w.add("delta", deltaMetrics(ma, mb));
            if (a != null) w.add("a_top_self", a.getAsJsonArray("top_self"));
            if (b != null) w.add("b_top_self", b.getAsJsonArray("top_self"));
            windows.add(w);
        }
        root.add("windows", windows);
        return root;
    }

    private JsonObject overallMetrics(JsonObject overall) {
        JsonObject out = new JsonObject();
        addTickMetrics(out, overall.getAsJsonObject("ticks"));
        addGcMetrics(out, overall.getAsJsonObject("gc"));
        if (overall.has("allocation")) {
            JsonObject a = overall.getAsJsonObject("allocation");
            out.addProperty("alloc_bytes", num(a, "bytes"));
            out.addProperty("alloc_count", num(a, "count"));
            out.addProperty("alloc_rate_mb_s", num(a, "rate_mb_per_s"));
        }
        if (overall.has("thread_states")) {
            JsonObject ts = overall.getAsJsonObject("thread_states");
            out.addProperty("active_cores", dbl(ts, "active_cores"));
            out.addProperty("wall_cores", dbl(ts, "wall_cores"));
            out.addProperty("active_ms", dbl(ts, "active"));
            out.addProperty("total_ms", dbl(ts, "total"));
            if (ts.has("states")) {
                for (Map.Entry<String, JsonElement> e : ts.getAsJsonObject("states").entrySet()) {
                    out.addProperty("state." + e.getKey(), e.getValue().getAsDouble());
                }
            }
        }
        if (overall.has("samples")) {
            JsonObject s = overall.getAsJsonObject("samples");
            out.addProperty("sample_value", dbl(s, "value"));
            out.addProperty("sample_events", dbl(s, "sample_events"));
        }
        out.addProperty("slow_tick_count", dbl(overall, "slow_tick_count"));
        out.addProperty("spike_count", dbl(overall, "spike_count"));
        out.addProperty("marker_count", dbl(overall, "marker_count"));
        if (overall.has("world")) {
            JsonObject w = overall.getAsJsonObject("world");
            if (w.has("deltas")) {
                long loaded = 0, unloaded = 0, spawned = 0, removed = 0;
                for (Map.Entry<String, JsonElement> e : w.getAsJsonObject("deltas").entrySet()) {
                    JsonObject d = e.getValue().getAsJsonObject();
                    loaded += num(d, "chunks_loaded");
                    unloaded += num(d, "chunks_unloaded");
                    spawned += num(d, "entities_spawned");
                    removed += num(d, "entities_removed");
                }
                out.addProperty("chunks_loaded", loaded);
                out.addProperty("chunks_unloaded", unloaded);
                out.addProperty("entities_spawned", spawned);
                out.addProperty("entities_removed", removed);
            }
            if (w.has("latest")) {
                long entities = 0, chunks = 0, players = 0;
                for (Map.Entry<String, JsonElement> e : w.getAsJsonObject("latest").entrySet()) {
                    JsonObject x = e.getValue().getAsJsonObject();
                    entities += num(x, "entities");
                    chunks += num(x, "chunks");
                    players += num(x, "players");
                }
                out.addProperty("latest_entities", entities);
                out.addProperty("latest_chunks", chunks);
                out.addProperty("latest_players", players);
            }
        }
        if (overall.has("jvm")) {
            JsonObject j = overall.getAsJsonObject("jvm");
            if (j.has("safepoints")) {
                JsonObject sp = j.getAsJsonObject("safepoints");
                out.addProperty("safepoint_count", num(sp, "count"));
                out.addProperty("safepoint_total_ms", num(sp, "total_ms"));
                out.addProperty("safepoint_max_ms", num(sp, "max_ms"));
            }
            if (j.has("compilations")) {
                JsonObject cp = j.getAsJsonObject("compilations");
                out.addProperty("compile_count", num(cp, "count"));
                out.addProperty("compile_total_ms", num(cp, "total_ms"));
            }
        }
        return out;
    }

    private JsonObject windowMetrics(JsonObject w) {
        if (w == null) {
            return new JsonObject();
        }
        JsonObject out = new JsonObject();
        if (w.has("ticks")) addTickMetrics(out, w.getAsJsonObject("ticks"));
        if (w.has("gc")) addGcMetrics(out, w.getAsJsonObject("gc"));
        if (w.has("allocation")) {
            JsonObject a = w.getAsJsonObject("allocation");
            out.addProperty("alloc_bytes", num(a, "bytes"));
            out.addProperty("alloc_count", num(a, "count"));
            out.addProperty("alloc_rate_mb_s", num(a, "rate_mb_per_s"));
        }
        if (w.has("thread_states")) {
            JsonObject ts = w.getAsJsonObject("thread_states");
            out.addProperty("active_cores", dbl(ts, "active_cores"));
            out.addProperty("wall_cores", dbl(ts, "wall_cores"));
            out.addProperty("active_ms", dbl(ts, "active"));
            out.addProperty("total_ms", dbl(ts, "total"));
            if (ts.has("states")) {
                for (Map.Entry<String, JsonElement> e : ts.getAsJsonObject("states").entrySet()) {
                    out.addProperty("state." + e.getKey(), e.getValue().getAsDouble());
                }
            }
        }
        if (w.has("samples")) {
            JsonObject s = w.getAsJsonObject("samples");
            out.addProperty("sample_value", dbl(s, "value"));
            out.addProperty("sample_events", dbl(s, "sample_events"));
        }
        return out;
    }

    private static void addTickMetrics(JsonObject out, JsonObject t) {
        if (t == null) return;
        out.addProperty("tick_count", dbl(t, "count"));
        out.addProperty("tick_mean_ms", dbl(t, "mean_ms"));
        out.addProperty("tick_p50_ms", dbl(t, "p50_ms"));
        out.addProperty("tick_p95_ms", dbl(t, "p95_ms"));
        out.addProperty("tick_p99_ms", dbl(t, "p99_ms"));
        out.addProperty("tick_max_ms", dbl(t, "max_ms"));
        out.addProperty("tick_slow_count", dbl(t, "slow_count"));
        out.addProperty("tick_over_50ms", dbl(t, "over_50ms"));
        out.addProperty("tick_over_100ms", dbl(t, "over_100ms"));
    }

    private static void addGcMetrics(JsonObject out, JsonObject g) {
        if (g == null) return;
        out.addProperty("gc_count", dbl(g, "count"));
        out.addProperty("gc_total_ms", dbl(g, "total_ms"));
        out.addProperty("gc_max_ms", dbl(g, "max_ms"));
        out.addProperty("gc_concurrent_count", dbl(g, "concurrent_count"));
    }

    private JsonObject deltaMetrics(JsonObject a, JsonObject b) {
        JsonObject delta = new JsonObject();
        Set<String> keys = new LinkedHashSet<>();
        keys.addAll(a.keySet());
        keys.addAll(b.keySet());
        for (String key : keys) {
            double va = a.has(key) ? a.get(key).getAsDouble() : 0.0d;
            double vb = b.has(key) ? b.get(key).getAsDouble() : 0.0d;
            JsonObject d = new JsonObject();
            d.addProperty("a", ProfileReport.round3(va));
            d.addProperty("b", ProfileReport.round3(vb));
            d.addProperty("delta", ProfileReport.round3(vb - va));
            if (va != 0.0d) {
                d.addProperty("delta_pct", ProfileReport.round3((vb - va) / Math.abs(va) * 100.0d));
            }
            delta.add(key, d);
        }
        return delta;
    }

    private JsonArray frameDiff(JsonArray a, JsonArray b) {
        Map<String, Double> ma = frameMap(a);
        Map<String, Double> mb = frameMap(b);
        List<JsonObject> list = new ArrayList<>();
        for (String key : union(ma.keySet(), mb.keySet())) {
            double va = ma.getOrDefault(key, 0.0d);
            double vb = mb.getOrDefault(key, 0.0d);
            JsonObject o = new JsonObject();
            o.addProperty("frame", key);
            o.addProperty("a", ProfileReport.round3(va));
            o.addProperty("b", ProfileReport.round3(vb));
            o.addProperty("delta", ProfileReport.round3(vb - va));
            if (va != 0.0d) o.addProperty("delta_pct", ProfileReport.round3((vb - va) / Math.abs(va) * 100.0d));
            list.add(o);
        }
        list.sort((x, y) -> Double.compare(Math.abs(y.get("delta").getAsDouble()), Math.abs(x.get("delta").getAsDouble())));
        JsonArray arr = new JsonArray();
        for (int i = 0; i < Math.min(this.reportA.topN, list.size()); i++) arr.add(list.get(i));
        return arr;
    }

    private JsonArray pluginDiff(JsonArray a, JsonArray b) {
        Map<String, double[]> ma = new LinkedHashMap<>();
        if (a != null) {
            for (JsonElement el : a) {
                JsonObject o = el.getAsJsonObject();
                ma.put(o.get("source").getAsString(), new double[]{o.get("self").getAsDouble(), o.get("owner").getAsDouble()});
            }
        }
        Map<String, double[]> mb = new LinkedHashMap<>();
        if (b != null) {
            for (JsonElement el : b) {
                JsonObject o = el.getAsJsonObject();
                mb.put(o.get("source").getAsString(), new double[]{o.get("self").getAsDouble(), o.get("owner").getAsDouble()});
            }
        }
        List<JsonObject> list = new ArrayList<>();
        for (String source : union(ma.keySet(), mb.keySet())) {
            double[] va = ma.getOrDefault(source, new double[2]);
            double[] vb = mb.getOrDefault(source, new double[2]);
            JsonObject o = new JsonObject();
            o.addProperty("source", source);
            o.addProperty("a_self", ProfileReport.round3(va[0]));
            o.addProperty("b_self", ProfileReport.round3(vb[0]));
            o.addProperty("delta_self", ProfileReport.round3(vb[0] - va[0]));
            o.addProperty("a_owner", ProfileReport.round3(va[1]));
            o.addProperty("b_owner", ProfileReport.round3(vb[1]));
            o.addProperty("delta_owner", ProfileReport.round3(vb[1] - va[1]));
            list.add(o);
        }
        list.sort((x, y) -> Double.compare(Math.abs(y.get("delta_owner").getAsDouble()), Math.abs(x.get("delta_owner").getAsDouble())));
        JsonArray arr = new JsonArray();
        for (int i = 0; i < Math.min(this.reportA.topN, list.size()); i++) arr.add(list.get(i));
        return arr;
    }

    private JsonArray taskDiff(JsonArray a, JsonArray b) {
        Map<String, double[]> ma = taskMap(a);
        Map<String, double[]> mb = taskMap(b);
        List<JsonObject> list = new ArrayList<>();
        for (String key : union(ma.keySet(), mb.keySet())) {
            double[] va = ma.getOrDefault(key, new double[2]);
            double[] vb = mb.getOrDefault(key, new double[2]);
            JsonObject o = new JsonObject();
            o.addProperty("task", key);
            o.addProperty("a", ProfileReport.round3(va[0]));
            o.addProperty("b", ProfileReport.round3(vb[0]));
            o.addProperty("delta", ProfileReport.round3(vb[0] - va[0]));
            o.addProperty("a_samples", (long) va[1]);
            o.addProperty("b_samples", (long) vb[1]);
            list.add(o);
        }
        list.sort((x, y) -> Double.compare(Math.abs(y.get("delta").getAsDouble()), Math.abs(x.get("delta").getAsDouble())));
        JsonArray arr = new JsonArray();
        for (int i = 0; i < Math.min(this.reportA.topN, list.size()); i++) arr.add(list.get(i));
        return arr;
    }

    private static Map<String, double[]> taskMap(JsonArray arr) {
        Map<String, double[]> map = new LinkedHashMap<>();
        if (arr == null) return map;
        for (JsonElement el : arr) {
            JsonObject o = el.getAsJsonObject();
            String key = o.get("task_class").getAsString() + " [" + o.get("source").getAsString() + "]";
            map.put(key, new double[]{o.get("time").getAsDouble(), o.get("samples").getAsDouble()});
        }
        return map;
    }

    private JsonObject stateDiff(JsonObject oa, JsonObject ob) {
        JsonObject out = new JsonObject();
        Map<String, Double> sa = stateMap(oa);
        Map<String, Double> sb = stateMap(ob);
        JsonArray list = new JsonArray();
        for (String state : union(sa.keySet(), sb.keySet())) {
            double va = sa.getOrDefault(state, 0.0d);
            double vb = sb.getOrDefault(state, 0.0d);
            JsonObject o = new JsonObject();
            o.addProperty("state", state);
            o.addProperty("a", ProfileReport.round3(va));
            o.addProperty("b", ProfileReport.round3(vb));
            o.addProperty("delta", ProfileReport.round3(vb - va));
            list.add(o);
        }
        out.add("states", list);
        double aa = oa.has("thread_states") ? oa.getAsJsonObject("thread_states").get("active_cores").getAsDouble() : 0;
        double ab = ob.has("thread_states") ? ob.getAsJsonObject("thread_states").get("active_cores").getAsDouble() : 0;
        out.addProperty("a_active_cores", ProfileReport.round3(aa));
        out.addProperty("b_active_cores", ProfileReport.round3(ab));
        out.addProperty("delta_active_cores", ProfileReport.round3(ab - aa));
        return out;
    }

    private static Map<String, Double> stateMap(JsonObject overall) {
        Map<String, Double> map = new LinkedHashMap<>();
        if (overall != null && overall.has("thread_states")) {
            JsonObject ts = overall.getAsJsonObject("thread_states");
            if (ts.has("states")) {
                for (Map.Entry<String, JsonElement> e : ts.getAsJsonObject("states").entrySet()) {
                    map.put(e.getKey(), e.getValue().getAsDouble());
                }
            }
        }
        return map;
    }

    private JsonArray allocClassDiff(JsonArray a, JsonArray b) {
        Map<String, long[]> ma = allocClassMap(a);
        Map<String, long[]> mb = allocClassMap(b);
        List<JsonObject> list = new ArrayList<>();
        for (String cls : union(ma.keySet(), mb.keySet())) {
            long[] va = ma.getOrDefault(cls, new long[2]);
            long[] vb = mb.getOrDefault(cls, new long[2]);
            JsonObject o = new JsonObject();
            o.addProperty("class_name", cls);
            o.addProperty("a_bytes", va[0]);
            o.addProperty("b_bytes", vb[0]);
            o.addProperty("delta_bytes", vb[0] - va[0]);
            o.addProperty("a_count", va[1]);
            o.addProperty("b_count", vb[1]);
            o.addProperty("delta_count", vb[1] - va[1]);
            list.add(o);
        }
        list.sort((x, y) -> Long.compare(Math.abs(y.get("delta_bytes").getAsLong()), Math.abs(x.get("delta_bytes").getAsLong())));
        JsonArray arr = new JsonArray();
        for (int i = 0; i < Math.min(this.reportA.topN, list.size()); i++) arr.add(list.get(i));
        return arr;
    }

    private static Map<String, long[]> allocClassMap(JsonArray arr) {
        Map<String, long[]> map = new LinkedHashMap<>();
        if (arr == null) return map;
        for (JsonElement el : arr) {
            JsonObject o = el.getAsJsonObject();
            map.put(o.get("class_name").getAsString(), new long[]{o.get("bytes").getAsLong(), o.get("count").getAsLong()});
        }
        return map;
    }

    private JsonObject gcCollectorDiff(JsonObject oa, JsonObject ob) {
        JsonObject out = new JsonObject();
        Map<String, JsonObject> ca = collectorMap(oa);
        Map<String, JsonObject> cb = collectorMap(ob);
        for (String collector : union(ca.keySet(), cb.keySet())) {
            JsonObject a = ca.getOrDefault(collector, new JsonObject());
            JsonObject b = cb.getOrDefault(collector, new JsonObject());
            JsonObject o = new JsonObject();
            long ac = num(a, "count"), bc = num(b, "count");
            double at = a.has("total_ms") ? a.get("total_ms").getAsDouble() : 0;
            double bt = b.has("total_ms") ? b.get("total_ms").getAsDouble() : 0;
            double am = a.has("max_ms") ? a.get("max_ms").getAsDouble() : 0;
            double bm = b.has("max_ms") ? b.get("max_ms").getAsDouble() : 0;
            o.addProperty("a_count", ac);
            o.addProperty("b_count", bc);
            o.addProperty("delta_count", bc - ac);
            o.addProperty("a_total_ms", ProfileReport.round3(at));
            o.addProperty("b_total_ms", ProfileReport.round3(bt));
            o.addProperty("delta_total_ms", ProfileReport.round3(bt - at));
            o.addProperty("a_max_ms", ProfileReport.round3(am));
            o.addProperty("b_max_ms", ProfileReport.round3(bm));
            out.add(collector, o);
        }
        return out;
    }

    private static Map<String, JsonObject> collectorMap(JsonObject overall) {
        Map<String, JsonObject> map = new LinkedHashMap<>();
        if (overall != null && overall.has("gc_collector_totals")) {
            for (Map.Entry<String, JsonElement> e : overall.getAsJsonObject("gc_collector_totals").entrySet()) {
                map.put(e.getKey(), e.getValue().getAsJsonObject());
            }
        }
        return map;
    }

    private JsonObject metadataChanges() {
        JsonObject pa = this.summaryA.getAsJsonObject("profile");
        JsonObject pb = this.summaryB.getAsJsonObject("profile");
        JsonObject out = new JsonObject();
        out.add("plugins", mapDelta(safeObject(pa, "plugins"), safeObject(pb, "plugins")));
        out.add("runtime", mapDelta(safeObject(pa, "runtime"), safeObject(pb, "runtime")));
        out.add("server_settings", mapDelta(safeObject(pa, "server_settings"), safeObject(pb, "server_settings")));
        out.addProperty("a_config_hash", ProfileReport.str(pa, "config_hash", ""));
        out.addProperty("b_config_hash", ProfileReport.str(pb, "config_hash", ""));
        out.addProperty("a_platform", ProfileReport.str(pa, "platform", ProfileReport.str(pa, "raw_platform", "")));
        out.addProperty("b_platform", ProfileReport.str(pb, "platform", ProfileReport.str(pb, "raw_platform", "")));
        out.addProperty("a_minecraft", ProfileReport.str(pa, "minecraft_version", ProfileReport.str(pa, "raw_minecraft_version", "")));
        out.addProperty("b_minecraft", ProfileReport.str(pb, "minecraft_version", ProfileReport.str(pb, "raw_minecraft_version", "")));
        out.add("a_world", pa.has("final_world") ? pa.get("final_world") : new JsonArray());
        out.add("b_world", pb.has("final_world") ? pb.get("final_world") : new JsonArray());
        return out;
    }

    private static JsonObject mapDelta(JsonObject a, JsonObject b) {
        JsonObject out = new JsonObject();
        Set<String> keys = union(a.keySet(), b.keySet());
        JsonObject changed = new JsonObject();
        for (String key : keys) {
            String va = a.has(key) ? a.get(key).toString() : null;
            String vb = b.has(key) ? b.get(key).toString() : null;
            if (va == null ? vb != null : !va.equals(vb)) {
                JsonObject change = new JsonObject();
                if (va != null) change.add("a", a.get(key));
                if (vb != null) change.add("b", b.get(key));
                changed.add(key, change);
            }
        }
        out.add("changed", changed);
        return out;
    }

    private JsonObject safeObject(JsonObject o, String key) {
        return o.has(key) && o.get(key).isJsonObject() ? o.getAsJsonObject(key) : new JsonObject();
    }

    private static Set<String> union(Set<String> a, Set<String> b) {
        Set<String> set = new LinkedHashSet<>();
        set.addAll(a);
        set.addAll(b);
        return set;
    }

    private static Map<String, Double> frameMap(JsonArray arr) {
        Map<String, Double> map = new LinkedHashMap<>();
        if (arr == null) return map;
        for (JsonElement el : arr) {
            JsonObject o = el.getAsJsonObject();
            map.put(o.get("frame").getAsString(), o.get("value").getAsDouble());
        }
        return map;
    }

    private static long num(JsonObject obj, String key) {
        return obj != null && obj.has(key) && !obj.get(key).isJsonNull() ? obj.get(key).getAsLong() : 0L;
    }

    // ---------------------------------------------------------------------
    // Markdown
    // ---------------------------------------------------------------------

    String buildMarkdown() {
        JsonObject diff = buildObject();
        JsonObject overall = diff.getAsJsonObject("overall");
        JsonObject prof = diff.getAsJsonObject("profiles");
        JsonObject pa = prof.getAsJsonObject("a");
        JsonObject pb = prof.getAsJsonObject("b");
        StringBuilder sb = new StringBuilder();
        sb.append("# spark deep profile diff\n\n");
        sb.append("- A: `").append(ProfileReport.str(pa, "file", "?")).append("` (").append(ProfileReport.str(pa, "duration_ms", "?")).append(" ms)\n");
        sb.append("- B: `").append(ProfileReport.str(pb, "file", "?")).append("` (").append(ProfileReport.str(pb, "duration_ms", "?")).append(" ms)\n");
        JsonObject metaChanges = prof.getAsJsonObject("metadata_changes");
        if (metaChanges.has("plugins") && metaChanges.getAsJsonObject("plugins").getAsJsonObject("changed").size() > 0) {
            sb.append("- plugin changes: `").append(metaChanges.getAsJsonObject("plugins").getAsJsonObject("changed").keySet()).append("`\n");
        }
        if (metaChanges.has("runtime") && metaChanges.getAsJsonObject("runtime").getAsJsonObject("changed").size() > 0) {
            sb.append("- runtime/JVM changes: `").append(metaChanges.getAsJsonObject("runtime").getAsJsonObject("changed").keySet()).append("` (").append(metaChanges.getAsJsonObject("runtime").getAsJsonObject("changed").size()).append(" keys)\n");
        }
        if (metaChanges.has("server_settings") && metaChanges.getAsJsonObject("server_settings").getAsJsonObject("changed").size() > 0) {
            sb.append("- server setting changes: ").append(metaChanges.getAsJsonObject("server_settings").getAsJsonObject("changed").size()).append(" keys\n");
        }
        sb.append("\n## Overall metrics\n\n");
        sb.append("| metric | A | B | delta | delta % |\n|---|---:|---:|---:|---:|\n");
        JsonObject deltas = overall.getAsJsonObject("delta");
        for (Map.Entry<String, JsonElement> e : deltas.entrySet()) {
            JsonObject d = e.getValue().getAsJsonObject();
            sb.append("| ").append(e.getKey()).append(" | ").append(d.get("a").getAsDouble()).append(" | ")
                    .append(d.get("b").getAsDouble()).append(" | ").append(d.get("delta").getAsDouble()).append(" | ");
            if (d.has("delta_pct")) sb.append(String.format(Locale.ROOT, "%.1f%%", d.get("delta_pct").getAsDouble()));
            else sb.append("-");
            sb.append(" |\n");
        }
        sb.append("\n## Top frame changes (self)\n\n");
        sb.append("| frame | A | B | delta | delta % |\n|---|---:|---:|---:|---:|\n");
        for (JsonElement el : overall.getAsJsonArray("frames_self")) {
            JsonObject o = el.getAsJsonObject();
            sb.append("| `").append(o.get("frame").getAsString()).append("` | ").append(o.get("a").getAsDouble()).append(" | ")
                    .append(o.get("b").getAsDouble()).append(" | ").append(o.get("delta").getAsDouble()).append(" | ");
            if (o.has("delta_pct")) sb.append(String.format(Locale.ROOT, "%.1f%%", o.get("delta_pct").getAsDouble()));
            else sb.append("-");
            sb.append(" |\n");
        }
        sb.append("\n## Attribution changes (owner)\n\n");
        sb.append("| source | A owner | B owner | delta | A self | B self |\n|---|---:|---:|---:|---:|---:|\n");
        for (JsonElement el : overall.getAsJsonArray("plugins")) {
            JsonObject o = el.getAsJsonObject();
            sb.append("| ").append(o.get("source").getAsString()).append(" | ").append(o.get("a_owner").getAsDouble())
                    .append(" | ").append(o.get("b_owner").getAsDouble()).append(" | ").append(o.get("delta_owner").getAsDouble())
                    .append(" | ").append(o.get("a_self").getAsDouble()).append(" | ").append(o.get("b_self").getAsDouble()).append(" |\n");
        }
        JsonArray taskDiff = overall.getAsJsonArray("scheduled_tasks");
        if (taskDiff != null && taskDiff.size() > 0) {
            sb.append("\n## Scheduler task changes\n\n| task | A | B | delta |\n|---|---:|---:|---:|\n");
            for (JsonElement el : taskDiff) {
                JsonObject o = el.getAsJsonObject();
                sb.append("| `").append(o.get("task").getAsString()).append("` | ").append(o.get("a").getAsDouble())
                        .append(" | ").append(o.get("b").getAsDouble()).append(" | ").append(o.get("delta").getAsDouble()).append(" |\n");
            }
        }
        JsonArray allocDiff = overall.getAsJsonArray("allocation_classes");
        if (allocDiff != null && allocDiff.size() > 0) {
            sb.append("\n## Allocation class changes\n\n| class | A MB | B MB | delta MB | delta count |\n|---|---:|---:|---:|---:|\n");
            for (JsonElement el : allocDiff) {
                JsonObject o = el.getAsJsonObject();
                sb.append("| `").append(o.get("class_name").getAsString()).append("` | ")
                        .append(String.format(Locale.ROOT, "%.2f", o.get("a_bytes").getAsLong() / 1e6))
                        .append(" | ").append(String.format(Locale.ROOT, "%.2f", o.get("b_bytes").getAsLong() / 1e6))
                        .append(" | ").append(String.format(Locale.ROOT, "%.2f", o.get("delta_bytes").getAsLong() / 1e6))
                        .append(" | ").append(o.get("delta_count").getAsLong()).append(" |\n");
            }
        }
        sb.append("\n## Windows\n\n");
        sb.append("| # | start | active cores A/B | tick p50 A/B | tick max A/B | GC max A/B | alloc MB/s A/B |\n");
        sb.append("|---:|---:|---|---|---|---|---|\n");
        for (JsonElement el : diff.getAsJsonArray("windows")) {
            JsonObject w = el.getAsJsonObject();
            JsonObject a = w.getAsJsonObject("a");
            JsonObject b = w.getAsJsonObject("b");
            sb.append("| ").append(w.get("index").getAsInt()).append(" | ")
                    .append(String.format(Locale.ROOT, "%.1fs", w.get("start_ms").getAsLong() / 1000.0d))
                    .append(" | ").append(ProfileReport.round3(dbl(a, "active_cores"))).append(" / ").append(ProfileReport.round3(dbl(b, "active_cores")))
                    .append(" | ").append(dbl(a, "tick_p50_ms")).append(" / ").append(dbl(b, "tick_p50_ms"))
                    .append(" | ").append(dbl(a, "tick_max_ms")).append(" / ").append(dbl(b, "tick_max_ms"))
                    .append(" | ").append(dbl(a, "gc_max_ms")).append(" / ").append(dbl(b, "gc_max_ms"))
                    .append(" | ").append(dbl(a, "alloc_rate_mb_s")).append(" / ").append(dbl(b, "alloc_rate_mb_s"))
                    .append(" |\n");
        }
        sb.append("\n_JSON schema: spark-deep-diff/1_\n");
        return sb.toString();
    }

    private static double dbl(JsonObject o, String key) {
        return o != null && o.has(key) ? o.get(key).getAsDouble() : 0.0d;
    }
}
