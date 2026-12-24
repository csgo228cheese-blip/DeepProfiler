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

import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.RuntimeMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Collects JVM/runtime/cgroup metadata for deep profiles.
 */
final class DeepMetadataHelper {
    private static final Pattern SECRET_ARG = Pattern.compile(
            "(?i)(-D[^=\\s]*(?:password|passwd|secret|token|key|auth|credential)[^=\\s]*=)\\S+"
    );

    private DeepMetadataHelper() {
    }

    static Map<String, String> collectRuntime() {
        Map<String, String> out = new LinkedHashMap<>();
        RuntimeMXBean runtime = ManagementFactory.getRuntimeMXBean();
        MemoryMXBean memory = ManagementFactory.getMemoryMXBean();

        put(out, "java.version", System.getProperty("java.version"));
        put(out, "java.vendor", System.getProperty("java.vendor"));
        put(out, "java.vm.name", System.getProperty("java.vm.name"));
        put(out, "java.vm.version", System.getProperty("java.vm.version"));
        put(out, "java.home", System.getProperty("java.home"));
        put(out, "os.name", System.getProperty("os.name"));
        put(out, "os.arch", System.getProperty("os.arch"));
        put(out, "os.version", System.getProperty("os.version"));
        out.put("cpus.available_processors", Integer.toString(Runtime.getRuntime().availableProcessors()));
        out.put("memory.heap.max_bytes", Long.toString(memory.getHeapMemoryUsage().getMax()));
        out.put("memory.heap.used_bytes", Long.toString(memory.getHeapMemoryUsage().getUsed()));
        out.put("memory.heap.committed_bytes", Long.toString(memory.getHeapMemoryUsage().getCommitted()));
        out.put("memory.heap.init_bytes", Long.toString(memory.getHeapMemoryUsage().getInit()));
        out.put("memory.non_heap.used_bytes", Long.toString(memory.getNonHeapMemoryUsage().getUsed()));
        out.put("memory.non_heap.max_bytes", Long.toString(memory.getNonHeapMemoryUsage().getMax()));
        out.put("runtime.uptime_ms", Long.toString(runtime.getUptime()));

        List<String> gcNames = new ArrayList<>();
        for (GarbageCollectorMXBean bean : ManagementFactory.getGarbageCollectorMXBeans()) {
            gcNames.add(bean.getName());
        }
        out.put("jvm.gc_collectors", String.join(", ", gcNames));

        List<String> flags = new ArrayList<>();
        for (String arg : runtime.getInputArguments()) {
            flags.add(redact(arg));
        }
        out.put("jvm.input_args", String.join(" ", flags));
        out.put("jvm.input_args_count", Integer.toString(flags.size()));

        collectCgroup(out);
        return out;
    }

    private static void collectCgroup(Map<String, String> out) {
        // cgroup v2
        String cpuMax = readFirstLine("/sys/fs/cgroup/cpu.max");
        if (cpuMax != null) {
            out.put("cgroup.cpu.max", cpuMax);
            String[] parts = cpuMax.trim().split("\\s+");
            if (parts.length == 2) {
                try {
                    long quota = Long.parseLong(parts[0]);
                    long period = Long.parseLong(parts[1]);
                    if (quota > 0 && period > 0) {
                        out.put("cgroup.cpu.limit_cores", String.format(Locale.ROOT, "%.4f", (double) quota / period));
                    }
                } catch (NumberFormatException ignored) {
                    // "max" means unlimited
                }
            }
        }
        String cpuStat = readFirstLine("/sys/fs/cgroup/cpu.stat");
        if (cpuStat != null) {
            out.put("cgroup.cpu.stat", cpuStat);
        }
        String cpuWeight = readFirstLine("/sys/fs/cgroup/cpu.weight");
        if (cpuWeight != null) {
            out.put("cgroup.cpu.weight", cpuWeight);
        }
        String cpuset = readFirstLine("/sys/fs/cgroup/cpuset.cpus.effective");
        if (cpuset != null) {
            out.put("cgroup.cpuset.cpus.effective", cpuset);
        }
        String memoryMax = readFirstLine("/sys/fs/cgroup/memory.max");
        if (memoryMax != null) {
            out.put("cgroup.memory.max", memoryMax);
        }
        String memoryCurrent = readFirstLine("/sys/fs/cgroup/memory.current");
        if (memoryCurrent != null) {
            out.put("cgroup.memory.current", memoryCurrent);
        }

        // cgroup v1
        String quota = readFirstLine("/sys/fs/cgroup/cpu/cpu.cfs_quota_us");
        String period = readFirstLine("/sys/fs/cgroup/cpu/cpu.cfs_period_us");
        if (quota != null) {
            out.put("cgroup.v1.cpu.cfs_quota_us", quota);
        }
        if (period != null) {
            out.put("cgroup.v1.cpu.cfs_period_us", period);
        }
        if (quota != null && period != null) {
            try {
                long q = Long.parseLong(quota.trim());
                long p = Long.parseLong(period.trim());
                if (q > 0 && p > 0) {
                    out.put("cgroup.v1.cpu.limit_cores", String.format(Locale.ROOT, "%.4f", (double) q / p));
                }
            } catch (NumberFormatException ignored) {
                // ignore malformed cgroup file
            }
        }
        String memLimit = readFirstLine("/sys/fs/cgroup/memory/memory.limit_in_bytes");
        if (memLimit != null) {
            out.put("cgroup.v1.memory.limit_in_bytes", memLimit);
        }
        String memUsage = readFirstLine("/sys/fs/cgroup/memory/memory.usage_in_bytes");
        if (memUsage != null) {
            out.put("cgroup.v1.memory.usage_in_bytes", memUsage);
        }
    }

    private static String readFirstLine(String path) {
        Path p = Paths.get(path);
        if (!Files.isReadable(p)) {
            return null;
        }
        try {
            List<String> lines = Files.readAllLines(p, StandardCharsets.UTF_8);
            return lines.isEmpty() ? null : lines.get(0).trim();
        } catch (IOException e) {
            return null;
        }
    }

    static String redact(String arg) {
        if (arg == null) {
            return "";
        }
        return SECRET_ARG.matcher(arg).replaceAll("$1***");
    }

    private static void put(Map<String, String> map, String key, String value) {
        if (value != null) {
            map.put(key, value);
        }
    }
}
