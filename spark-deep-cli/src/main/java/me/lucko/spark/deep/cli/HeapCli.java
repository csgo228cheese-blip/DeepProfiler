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
import com.google.gson.JsonObject;
import me.lucko.spark.proto.SparkDeepProtos;
import me.lucko.spark.proto.SparkSamplerProtos;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * HPROF retained/dominator analysis, heap diff and allocation-profile correlation.
 */
final class HeapCli {
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().serializeNulls().create();

    private HeapCli() {
    }

    static void run(String[] args) throws Exception {
        if (args.length < 3) {
            throw new CliException("usage: heap summary <dump.hprof> [--top n] [--profile sparkprofile] [--json out] [--markdown out]\n" +
                    "       heap diff <a.hprof> <b.hprof> [--top n] [--json out] [--markdown out]");
        }
        String sub = args[1].toLowerCase(Locale.ROOT);
        if (sub.equals("summary")) {
            Path hprof = Paths.get(args[2]);
            CliOptions options = CliOptions.parse(args, 3);
            int top = Math.max(1, options.getInt("top", 25));
            Map<String, String> classSources = new LinkedHashMap<>();
            SparkSamplerProtos.SamplerData allocProfile = null;
            String profileFile = options.get("profile", null);
            if (profileFile != null) {
                allocProfile = loadProfile(Paths.get(profileFile));
                classSources.putAll(allocProfile.getClassSourcesMap());
            }
            System.err.println("parsing " + hprof + " ...");
            long t0 = System.currentTimeMillis();
            HprofAnalyzer.HeapSummary summary = HprofAnalyzer.analyze(hprof, classSources, top);
            System.err.println("parsed in " + ((System.currentTimeMillis() - t0) / 1000.0) + "s");
            JsonObject json = summaryJson(summary, top, profileFile, allocProfile);
            String markdown = summaryMarkdown(summary, json, top);
            output(options, json, markdown);
            return;
        }
        if (sub.equals("diff")) {
            if (args.length < 4) {
                throw new CliException("usage: heap diff <a.hprof> <b.hprof> [--top n] [--json out] [--markdown out]");
            }
            Path a = Paths.get(args[2]);
            Path b = Paths.get(args[3]);
            CliOptions options = CliOptions.parse(args, 4);
            int top = Math.max(1, options.getInt("top", 25));
            System.err.println("parsing A: " + a + " ...");
            long t0 = System.currentTimeMillis();
            HprofAnalyzer.HeapSummary sa = HprofAnalyzer.analyze(a, Collections.emptyMap(), top);
            System.err.println("A parsed in " + ((System.currentTimeMillis() - t0) / 1000.0) + "s");
            System.gc();
            System.err.println("parsing B: " + b + " ...");
            t0 = System.currentTimeMillis();
            HprofAnalyzer.HeapSummary sb = HprofAnalyzer.analyze(b, Collections.emptyMap(), top);
            System.err.println("B parsed in " + ((System.currentTimeMillis() - t0) / 1000.0) + "s");
            JsonObject json = diffJson(sa, sb, top);
            String markdown = diffMarkdown(sa, sb, json, top);
            output(options, json, markdown);
            return;
        }
        throw new CliException("unknown heap subcommand: " + sub + " (expected summary or diff)");
    }

    private static void output(CliOptions options, JsonObject json, String markdown) throws IOException {
        if (options.has("markdown")) {
            Path out = Paths.get(options.require("markdown"));
            Files.write(out, markdown.getBytes(StandardCharsets.UTF_8));
            System.out.println("wrote " + out);
        } else {
            System.out.println(markdown);
        }
        if (options.has("json")) {
            Path out = Paths.get(options.require("json"));
            Files.write(out, GSON.toJson(json).getBytes(StandardCharsets.UTF_8));
            System.out.println("wrote " + out);
        }
    }

    private static SparkSamplerProtos.SamplerData loadProfile(Path path) {
        try {
            return SparkSamplerProtos.SamplerData.parseFrom(Files.readAllBytes(path));
        } catch (IOException e) {
            throw new CliException("failed to read profile " + path + ": " + e.getMessage());
        }
    }

    // ---------------------------------------------------------------------
    // Summary JSON/Markdown
    // ---------------------------------------------------------------------

    private static JsonObject summaryJson(HprofAnalyzer.HeapSummary s, int top, String profileFile, SparkSamplerProtos.SamplerData allocProfile) {
        JsonObject root = new JsonObject();
        root.addProperty("schema", "spark-deep-heap/1");
        root.addProperty("file", s.file);
        root.addProperty("timestamp_ms", s.timestampMs);
        root.addProperty("id_size", s.idSize);
        root.addProperty("node_count", s.nodeCount);
        root.addProperty("reachable_objects", s.reachableCount);
        root.addProperty("unreachable_objects", s.unreachableCount);
        root.addProperty("reachable_shallow_bytes", s.reachableShallowBytes);
        root.addProperty("reachable_shallow_mb", round(s.reachableShallowBytes / 1_000_000.0));
        root.addProperty("regular_objects", s.totalObjects);

        List<HprofAnalyzer.ClassStat> byShallow = new ArrayList<>(s.classes.values());
        byShallow.sort((a, b) -> Long.compare(b.shallowBytes, a.shallowBytes));
        JsonArray topShallow = new JsonArray();
        for (int i = 0; i < Math.min(top, byShallow.size()); i++) topShallow.add(classJson(byShallow.get(i)));
        root.add("top_classes_shallow", topShallow);

        List<HprofAnalyzer.ClassStat> byRetained = new ArrayList<>(s.classes.values());
        byRetained.sort((a, b) -> Long.compare(b.retainedBytes, a.retainedBytes));
        JsonArray topRetainedClasses = new JsonArray();
        for (int i = 0; i < Math.min(top, byRetained.size()); i++) topRetainedClasses.add(classJson(byRetained.get(i)));
        root.add("top_classes_retained", topRetainedClasses);

        List<HprofAnalyzer.SourceStat> sources = new ArrayList<>(s.sources.values());
        sources.sort((a, b) -> Long.compare(b.shallowBytes, a.shallowBytes));
        JsonArray sourceArr = new JsonArray();
        for (HprofAnalyzer.SourceStat ss : sources) {
            JsonObject o = new JsonObject();
            o.addProperty("source", ss.source);
            o.addProperty("count", ss.count);
            o.addProperty("shallow_bytes", ss.shallowBytes);
            o.addProperty("retained_bytes", ss.retainedBytes);
            sourceArr.add(o);
        }
        root.add("sources", sourceArr);

        List<HprofAnalyzer.LoaderStat> loaders = new ArrayList<>(s.loaders.values());
        loaders.sort((a, b) -> Long.compare(b.shallowBytes, a.shallowBytes));
        JsonArray loaderArr = new JsonArray();
        for (int i = 0; i < Math.min(top, loaders.size()); i++) {
            HprofAnalyzer.LoaderStat ls = loaders.get(i);
            JsonObject o = new JsonObject();
            o.addProperty("loader_id", ls.loaderId);
            o.addProperty("loader_class", ls.loaderClass);
            o.addProperty("count", ls.count);
            o.addProperty("shallow_bytes", ls.shallowBytes);
            loaderArr.add(o);
        }
        root.add("loaders", loaderArr);

        JsonArray retained = new JsonArray();
        for (HprofAnalyzer.ObjectStat os : s.topRetained) {
            JsonObject o = new JsonObject();
            o.addProperty("object_id", Long.toHexString(os.objectId));
            o.addProperty("class_name", os.className);
            o.addProperty("source", os.source);
            o.addProperty("shallow_bytes", os.shallowBytes);
            o.addProperty("retained_bytes", os.retainedBytes);
            JsonArray chain = new JsonArray();
            for (HprofAnalyzer.ChainEntry ce : os.dominatorChain) {
                JsonObject c = new JsonObject();
                c.addProperty("object_id", Long.toHexString(ce.objectId));
                c.addProperty("class_name", ce.className);
                c.addProperty("shallow_bytes", ce.shallowBytes);
                c.addProperty("retained_bytes", ce.retainedBytes);
                chain.add(c);
            }
            o.add("dominator_chain", chain);
            JsonArray children = new JsonArray();
            for (HprofAnalyzer.ObjectStat child : os.topChildren) {
                JsonObject c = new JsonObject();
                c.addProperty("object_id", Long.toHexString(child.objectId));
                c.addProperty("class_name", child.className);
                c.addProperty("source", child.source);
                c.addProperty("shallow_bytes", child.shallowBytes);
                c.addProperty("retained_bytes", child.retainedBytes);
                children.add(c);
            }
            o.add("top_dominated_children", children);
            retained.add(o);
        }
        root.add("top_retained_objects", retained);

        JsonArray arrays = new JsonArray();
        for (HprofAnalyzer.ArrayStat a : s.biggestArrays) {
            JsonObject o = new JsonObject();
            o.addProperty("object_id", Long.toHexString(a.objectId));
            o.addProperty("class_name", a.className);
            o.addProperty("source", a.source);
            o.addProperty("elements", a.elements);
            o.addProperty("shallow_bytes", a.shallowBytes);
            arrays.add(o);
        }
        root.add("biggest_arrays", arrays);

        JsonArray caches = new JsonArray();
        for (HprofAnalyzer.StaticCacheStat c : s.staticCaches) {
            JsonObject o = new JsonObject();
            o.addProperty("object_id", Long.toHexString(c.objectId));
            o.addProperty("class_name", c.className);
            o.addProperty("source", c.source);
            o.addProperty("retained_bytes", c.retainedBytes);
            o.addProperty("static_refs", c.staticRefs);
            caches.add(o);
        }
        root.add("static_caches", caches);

        if (profileFile != null && allocProfile != null) {
            root.add("allocation_profile", allocationCorrelationJson(profileFile, allocProfile, s, top));
        }
        return root;
    }

    private static JsonObject classJson(HprofAnalyzer.ClassStat c) {
        JsonObject o = new JsonObject();
        o.addProperty("class_name", c.className);
        o.addProperty("source", c.source);
        o.addProperty("count", c.count);
        o.addProperty("shallow_bytes", c.shallowBytes);
        o.addProperty("retained_bytes", c.retainedBytes);
        return o;
    }

    private static JsonObject allocationCorrelationJson(String profileFile, SparkSamplerProtos.SamplerData profile,
                                                         HprofAnalyzer.HeapSummary heap, int top) {
        JsonObject out = new JsonObject();
        out.addProperty("profile_file", profileFile);
        boolean deep = profile.hasDeepProfile() && profile.getDeepProfile().getFormatVersion() > 0;
        out.addProperty("deep_profile", deep);
        if (!deep) {
            out.addProperty("note", "profile has no spark-deep allocation class histogram");
            return out;
        }
        SparkDeepProtos.DeepProfileData deepData = profile.getDeepProfile();
        List<SparkDeepProtos.AllocClass> alloc = new ArrayList<>(deepData.getAllocClassesList());
        alloc.sort((a, b) -> Long.compare(b.getBytes(), a.getBytes()));
        JsonArray arr = new JsonArray();
        for (int i = 0; i < Math.min(top, alloc.size()); i++) {
            SparkDeepProtos.AllocClass ac = alloc.get(i);
            JsonObject o = new JsonObject();
            o.addProperty("class_name", ac.getClassName());
            o.addProperty("alloc_bytes", ac.getBytes());
            o.addProperty("alloc_count", ac.getCount());
            HprofAnalyzer.ClassStat cs = heap.classes.get(ac.getClassName());
            if (cs != null) {
                o.addProperty("heap_instances", cs.count);
                o.addProperty("heap_shallow_bytes", cs.shallowBytes);
                o.addProperty("heap_retained_bytes", cs.retainedBytes);
                o.addProperty("retained_to_alloc_ratio", ac.getBytes() > 0
                        ? round((double) cs.retainedBytes / (double) ac.getBytes()) : 0.0);
            } else {
                o.add("heap_instances", null);
                o.add("heap_shallow_bytes", null);
                o.add("heap_retained_bytes", null);
            }
            arr.add(o);
        }
        out.addProperty("mode", deepData.getMetadata().getMode());
        out.addProperty("alloc_live_only", deepData.getMetadata().getAllocationLiveOnly());
        out.add("allocation_classes", arr);
        return out;
    }

    private static String summaryMarkdown(HprofAnalyzer.HeapSummary s, JsonObject json, int top) {
        StringBuilder sb = new StringBuilder();
        sb.append("# HPROF heap summary\n\n");
        sb.append("- file: `").append(s.file).append("`\n");
        sb.append("- dump timestamp: ").append(s.timestampMs).append(" ms\n");
        sb.append("- objects: reachable ").append(s.reachableCount).append(", unreachable ").append(s.unreachableCount)
                .append(", total nodes ").append(s.nodeCount).append("\n");
        sb.append(String.format(Locale.ROOT, "- reachable shallow: %.2f MB (%d bytes)\n\n", s.reachableShallowBytes / 1e6, s.reachableShallowBytes));

        sb.append("## Sources / plugins\n\n| source | objects | shallow MB | retained-attributed MB |\n|---|---:|---:|---:|\n");
        for (var e : json.getAsJsonArray("sources")) {
            JsonObject o = e.getAsJsonObject();
            sb.append("| ").append(o.get("source").getAsString()).append(" | ").append(o.get("count").getAsLong())
                    .append(" | ").append(round(o.get("shallow_bytes").getAsLong() / 1e6))
                    .append(" | ").append(round(o.get("retained_bytes").getAsLong() / 1e6)).append(" |\n");
        }
        sb.append("\n## Top classes by shallow size\n\n| class | source | count | shallow MB | retained MB |\n|---|---|---:|---:|---:|\n");
        for (var e : json.getAsJsonArray("top_classes_shallow")) {
            JsonObject o = e.getAsJsonObject();
            sb.append("| `").append(o.get("class_name").getAsString()).append("` | ").append(o.get("source").getAsString())
                    .append(" | ").append(o.get("count").getAsLong()).append(" | ").append(round(o.get("shallow_bytes").getAsLong() / 1e6))
                    .append(" | ").append(round(o.get("retained_bytes").getAsLong() / 1e6)).append(" |\n");
        }
        sb.append("\n## Top classes by retained (dominant-chain attribution)\n\n| class | source | count | shallow MB | retained MB |\n|---|---|---:|---:|---:|\n");
        for (var e : json.getAsJsonArray("top_classes_retained")) {
            JsonObject o = e.getAsJsonObject();
            sb.append("| `").append(o.get("class_name").getAsString()).append("` | ").append(o.get("source").getAsString())
                    .append(" | ").append(o.get("count").getAsLong()).append(" | ").append(round(o.get("shallow_bytes").getAsLong() / 1e6))
                    .append(" | ").append(round(o.get("retained_bytes").getAsLong() / 1e6)).append(" |\n");
        }
        sb.append("\n## Top retained objects (dominators)\n\n");
        for (var e : json.getAsJsonArray("top_retained_objects")) {
            JsonObject o = e.getAsJsonObject();
            sb.append("- `").append(o.get("class_name").getAsString()).append("` id `0x").append(o.get("object_id").getAsString())
                    .append("` retained ").append(round(o.get("retained_bytes").getAsLong() / 1e6))
                    .append(" MB (shallow ").append(round(o.get("shallow_bytes").getAsLong() / 1e6)).append(" MB, source ")
                    .append(o.get("source").getAsString()).append(")\n");
            JsonArray chain = o.getAsJsonArray("dominator_chain");
            if (chain.size() > 1) {
                sb.append("  - held by: ");
                for (int i = 1; i < Math.min(5, chain.size()); i++) {
                    JsonObject c = chain.get(i).getAsJsonObject();
                    if (i > 1) sb.append(" <- ");
                    sb.append("`").append(c.get("class_name").getAsString()).append("` (")
                            .append(round(c.get("retained_bytes").getAsLong() / 1e6)).append(" MB)");
                }
                sb.append("\n");
            }
            JsonArray children = o.getAsJsonArray("top_dominated_children");
            if (children.size() > 0) {
                sb.append("  - largest dominated: ");
                for (int i = 0; i < Math.min(4, children.size()); i++) {
                    JsonObject c = children.get(i).getAsJsonObject();
                    if (i > 0) sb.append(", ");
                    sb.append("`").append(c.get("class_name").getAsString()).append("` (")
                            .append(round(c.get("retained_bytes").getAsLong() / 1e6)).append(" MB)");
                }
                sb.append("\n");
            }
        }
        sb.append("\n## Biggest arrays\n\n| array class | elements | MB | source |\n|---|---:|---:|---|\n");
        for (var e : json.getAsJsonArray("biggest_arrays")) {
            JsonObject o = e.getAsJsonObject();
            sb.append("| `").append(o.get("class_name").getAsString()).append("` | ").append(o.get("elements").getAsLong())
                    .append(" | ").append(round(o.get("shallow_bytes").getAsLong() / 1e6))
                    .append(" | ").append(o.get("source").getAsString()).append(" |\n");
        }
        sb.append("\n## Top static caches (class objects)\n\n| class object | retained MB | static refs |\n|---|---:|---:|\n");
        for (var e : json.getAsJsonArray("static_caches")) {
            JsonObject o = e.getAsJsonObject();
            sb.append("| `").append(o.get("class_name").getAsString()).append("` | ")
                    .append(round(o.get("retained_bytes").getAsLong() / 1e6)).append(" | ")
                    .append(o.get("static_refs").getAsInt()).append(" |\n");
        }
        sb.append("\n## Loaders\n\n| loader | class | objects | shallow MB |\n|---|---|---:|---:|\n");
        for (var e : json.getAsJsonArray("loaders")) {
            JsonObject o = e.getAsJsonObject();
            sb.append("| ").append(o.get("loader_id").getAsString()).append(" | `").append(o.get("loader_class").getAsString())
                    .append("` | ").append(o.get("count").getAsLong()).append(" | ")
                    .append(round(o.get("shallow_bytes").getAsLong() / 1e6)).append(" |\n");
        }
        if (json.has("allocation_profile")) {
            JsonObject ap = json.getAsJsonObject("allocation_profile");
            sb.append("\n## Correlation with allocation profile\n\n- profile: `").append(ap.get("profile_file").getAsString()).append("`\n");
            if (ap.has("allocation_classes")) {
                sb.append("\n| allocated class | alloc MB | alloc count | heap instances | heap shallow MB | heap retained MB |\n|---|---:|---:|---:|---:|---:|\n");
                for (var e : ap.getAsJsonArray("allocation_classes")) {
                    JsonObject o = e.getAsJsonObject();
                    sb.append("| `").append(o.get("class_name").getAsString()).append("` | ")
                            .append(round(o.get("alloc_bytes").getAsLong() / 1e6)).append(" | ")
                            .append(o.get("alloc_count").getAsLong()).append(" | ")
                            .append(o.has("heap_instances") && !o.get("heap_instances").isJsonNull() ? o.get("heap_instances").getAsLong() : "-")
                            .append(" | ");
                    if (o.has("heap_shallow_bytes") && !o.get("heap_shallow_bytes").isJsonNull()) {
                        sb.append(round(o.get("heap_shallow_bytes").getAsLong() / 1e6));
                    } else {
                        sb.append("-");
                    }
                    sb.append(" | ");
                    if (o.has("heap_retained_bytes") && !o.get("heap_retained_bytes").isJsonNull()) {
                        sb.append(round(o.get("heap_retained_bytes").getAsLong() / 1e6));
                    } else {
                        sb.append("-");
                    }
                    sb.append(" |\n");
                }
            }
        }
        sb.append("\n_JSON schema: spark-deep-heap/1_\n");
        return sb.toString();
    }

    // ---------------------------------------------------------------------
    // Heap diff
    // ---------------------------------------------------------------------

    private static JsonObject diffJson(HprofAnalyzer.HeapSummary a, HprofAnalyzer.HeapSummary b, int top) {
        JsonObject root = new JsonObject();
        root.addProperty("schema", "spark-deep-heap-diff/1");
        root.add("a", heapMetaJson(a));
        root.add("b", heapMetaJson(b));
        JsonObject totals = new JsonObject();
        totals.add("reachable_objects", delta(a.reachableCount, b.reachableCount));
        totals.add("unreachable_objects", delta(a.unreachableCount, b.unreachableCount));
        totals.add("reachable_shallow_bytes", delta(a.reachableShallowBytes, b.reachableShallowBytes));
        root.add("delta", totals);

        JsonArray classes = new JsonArray();
        Set<String> classNames = new LinkedHashSet<>();
        classNames.addAll(a.classes.keySet());
        classNames.addAll(b.classes.keySet());
        List<JsonObject> classObjs = new ArrayList<>();
        for (String name : classNames) {
            HprofAnalyzer.ClassStat ca = a.classes.get(name);
            HprofAnalyzer.ClassStat cb = b.classes.get(name);
            JsonObject o = new JsonObject();
            o.addProperty("class_name", name);
            o.addProperty("source", cb != null ? cb.source : ca != null ? ca.source : "Unknown");
            o.addProperty("a_count", ca == null ? 0 : ca.count);
            o.addProperty("b_count", cb == null ? 0 : cb.count);
            o.addProperty("delta_count", (cb == null ? 0 : cb.count) - (ca == null ? 0 : ca.count));
            o.addProperty("a_shallow_bytes", ca == null ? 0 : ca.shallowBytes);
            o.addProperty("b_shallow_bytes", cb == null ? 0 : cb.shallowBytes);
            o.addProperty("delta_shallow_bytes", (cb == null ? 0 : cb.shallowBytes) - (ca == null ? 0 : ca.shallowBytes));
            o.addProperty("a_retained_bytes", ca == null ? 0 : ca.retainedBytes);
            o.addProperty("b_retained_bytes", cb == null ? 0 : cb.retainedBytes);
            o.addProperty("delta_retained_bytes", (cb == null ? 0 : cb.retainedBytes) - (ca == null ? 0 : ca.retainedBytes));
            classObjs.add(o);
        }
        classObjs.sort((x, y) -> Long.compare(
                Math.abs(y.get("delta_retained_bytes").getAsLong()),
                Math.abs(x.get("delta_retained_bytes").getAsLong())));
        for (int i = 0; i < Math.min(top, classObjs.size()); i++) classes.add(classObjs.get(i));
        root.add("class_deltas", classes);

        JsonArray sources = new JsonArray();
        Set<String> sourceNames = new LinkedHashSet<>();
        sourceNames.addAll(a.sources.keySet());
        sourceNames.addAll(b.sources.keySet());
        List<JsonObject> sourceObjs = new ArrayList<>();
        for (String name : sourceNames) {
            HprofAnalyzer.SourceStat sa = a.sources.get(name);
            HprofAnalyzer.SourceStat sb = b.sources.get(name);
            JsonObject o = new JsonObject();
            o.addProperty("source", name);
            o.addProperty("a_count", sa == null ? 0 : sa.count);
            o.addProperty("b_count", sb == null ? 0 : sb.count);
            o.addProperty("delta_count", (sb == null ? 0 : sb.count) - (sa == null ? 0 : sa.count));
            o.addProperty("a_shallow_bytes", sa == null ? 0 : sa.shallowBytes);
            o.addProperty("b_shallow_bytes", sb == null ? 0 : sb.shallowBytes);
            o.addProperty("delta_shallow_bytes", (sb == null ? 0 : sb.shallowBytes) - (sa == null ? 0 : sa.shallowBytes));
            o.addProperty("a_retained_bytes", sa == null ? 0 : sa.retainedBytes);
            o.addProperty("b_retained_bytes", sb == null ? 0 : sb.retainedBytes);
            o.addProperty("delta_retained_bytes", (sb == null ? 0 : sb.retainedBytes) - (sa == null ? 0 : sa.retainedBytes));
            sourceObjs.add(o);
        }
        sourceObjs.sort((x, y) -> Long.compare(
                Math.abs(y.get("delta_shallow_bytes").getAsLong()),
                Math.abs(x.get("delta_shallow_bytes").getAsLong())));
        for (int i = 0; i < Math.min(top, sourceObjs.size()); i++) sources.add(sourceObjs.get(i));
        root.add("source_deltas", sources);

        JsonArray topRetainedB = new JsonArray();
        for (int i = 0; i < Math.min(top, b.topRetained.size()); i++) {
            HprofAnalyzer.ObjectStat os = b.topRetained.get(i);
            JsonObject o = new JsonObject();
            o.addProperty("object_id", Long.toHexString(os.objectId));
            o.addProperty("class_name", os.className);
            o.addProperty("source", os.source);
            o.addProperty("shallow_bytes", os.shallowBytes);
            o.addProperty("retained_bytes", os.retainedBytes);
            topRetainedB.add(o);
        }
        root.add("b_top_retained_objects", topRetainedB);
        return root;
    }

    private static JsonObject heapMetaJson(HprofAnalyzer.HeapSummary s) {
        JsonObject o = new JsonObject();
        o.addProperty("file", s.file);
        o.addProperty("timestamp_ms", s.timestampMs);
        o.addProperty("node_count", s.nodeCount);
        o.addProperty("reachable_objects", s.reachableCount);
        o.addProperty("unreachable_objects", s.unreachableCount);
        o.addProperty("reachable_shallow_bytes", s.reachableShallowBytes);
        return o;
    }

    private static JsonObject delta(long a, long b) {
        JsonObject o = new JsonObject();
        o.addProperty("a", a);
        o.addProperty("b", b);
        o.addProperty("delta", b - a);
        return o;
    }

    private static String diffMarkdown(HprofAnalyzer.HeapSummary a, HprofAnalyzer.HeapSummary b, JsonObject json, int top) {
        StringBuilder sb = new StringBuilder();
        sb.append("# HPROF heap diff\n\n");
        sb.append("- A: `").append(a.file).append("` (").append(a.reachableCount).append(" reachable, ")
                .append(round(a.reachableShallowBytes / 1e6)).append(" MB shallow)\n");
        sb.append("- B: `").append(b.file).append("` (").append(b.reachableCount).append(" reachable, ")
                .append(round(b.reachableShallowBytes / 1e6)).append(" MB shallow)\n");
        JsonObject d = json.getAsJsonObject("delta");
        sb.append("- delta reachable objects: ").append(d.getAsJsonObject("reachable_objects").get("delta").getAsLong())
                .append(", shallow MB: ").append(round(d.getAsJsonObject("reachable_shallow_bytes").get("delta").getAsLong() / 1e6)).append("\n\n");

        sb.append("## Class changes (largest absolute retained delta)\n\n");
        sb.append("| class | count A/B | shallow MB A/B | delta shallow | retained MB A/B | delta retained |\n|---|---:|---:|---:|---:|---:|\n");
        for (var e : json.getAsJsonArray("class_deltas")) {
            JsonObject o = e.getAsJsonObject();
            sb.append("| `").append(o.get("class_name").getAsString()).append("` | ")
                    .append(o.get("a_count").getAsLong()).append(" / ").append(o.get("b_count").getAsLong())
                    .append(" | ").append(round(o.get("a_shallow_bytes").getAsLong() / 1e6)).append(" / ")
                    .append(round(o.get("b_shallow_bytes").getAsLong() / 1e6))
                    .append(" | ").append(round(o.get("delta_shallow_bytes").getAsLong() / 1e6))
                    .append(" | ").append(round(o.get("a_retained_bytes").getAsLong() / 1e6)).append(" / ")
                    .append(round(o.get("b_retained_bytes").getAsLong() / 1e6))
                    .append(" | ").append(round(o.get("delta_retained_bytes").getAsLong() / 1e6)).append(" |\n");
        }
        sb.append("\n## Source/plugin changes\n\n| source | objects A/B | shallow MB A/B | delta shallow | retained MB A/B | delta retained |\n|---|---:|---:|---:|---:|---:|\n");
        for (var e : json.getAsJsonArray("source_deltas")) {
            JsonObject o = e.getAsJsonObject();
            sb.append("| ").append(o.get("source").getAsString()).append(" | ")
                    .append(o.get("a_count").getAsLong()).append(" / ").append(o.get("b_count").getAsLong())
                    .append(" | ").append(round(o.get("a_shallow_bytes").getAsLong() / 1e6)).append(" / ")
                    .append(round(o.get("b_shallow_bytes").getAsLong() / 1e6))
                    .append(" | ").append(round(o.get("delta_shallow_bytes").getAsLong() / 1e6))
                    .append(" | ").append(round(o.get("a_retained_bytes").getAsLong() / 1e6)).append(" / ")
                    .append(round(o.get("b_retained_bytes").getAsLong() / 1e6))
                    .append(" | ").append(round(o.get("delta_retained_bytes").getAsLong() / 1e6)).append(" |\n");
        }
        sb.append("\n## Top retained objects in B\n\n| object | class | retained MB | shallow MB |\n|---|---|---:|---:|\n");
        for (var e : json.getAsJsonArray("b_top_retained_objects")) {
            JsonObject o = e.getAsJsonObject();
            sb.append("| `0x").append(o.get("object_id").getAsString()).append("` | `").append(o.get("class_name").getAsString())
                    .append("` | ").append(round(o.get("retained_bytes").getAsLong() / 1e6))
                    .append(" | ").append(round(o.get("shallow_bytes").getAsLong() / 1e6)).append(" |\n");
        }
        sb.append("\n_JSON schema: spark-deep-heap-diff/1_\n");
        return sb.toString();
    }

    private static double round(double v) {
        if (Double.isNaN(v) || Double.isInfinite(v)) return 0;
        return Math.round(v * 1000.0) / 1000.0;
    }
}
