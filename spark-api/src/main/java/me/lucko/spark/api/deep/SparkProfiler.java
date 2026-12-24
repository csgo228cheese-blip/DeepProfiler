/*
 * This file is part of spark, licensed under the MIT License.
 *
 *  Copyright (c) lucko (Luck) <luck@lucko.me>
 *  Copyright (c) contributors
 *
 *  Permission is hereby granted, free of charge, to any person obtaining a copy
 *  of this software and associated documentation files (the "Software"), to deal
 *  in the Software without restriction, including without limitation the rights
 *  to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 *  copies of the Software, and to permit persons to whom the Software is
 *  furnished to do so, subject to the following conditions:
 *
 *  The above copyright notice and this permission notice shall be included in all
 *  copies or substantial portions of the Software.
 *
 *  THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 *  IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 *  FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 *  AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 *  LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 *  OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 *  SOFTWARE.
 */

package me.lucko.spark.api.deep;

/**
 * Static, dependency-free marker API for DeepProfiler, a fork of spark.
 *
 * <p>Plugins can call {@link #addMarker(String)} from any thread; the marker is
 * attached to the currently recording profile timeline (background or manual). When
 * spark is not recording, the call is a cheap no-op.</p>
 *
 * <p>The class is safe to bundle inside another plugin: if the copy loaded by the
 * other plugin's classloader has no directly installed sink, it falls back to
 * invoking the Bukkit plugin named {@code spark} reflectively.</p>
 */
public final class SparkProfiler {

    public interface MarkerSink {
        void mark(String category, String label);
    }

    private static volatile MarkerSink sink;

    /**
     * Installs the active sink. Intended for spark itself.
     *
     * @param newSink the sink, or null to remove
     */
    public static void install(MarkerSink newSink) {
        sink = newSink;
    }

    /**
     * Adds a marker with the default {@code custom} category.
     *
     * @param label marker text
     */
    public static void addMarker(String label) {
        addMarker("custom", label);
    }

    /**
     * Adds a marker to the active profile timeline.
     *
     * @param category short marker category
     * @param label marker text
     */
    public static void addMarker(String category, String label) {
        if (label == null) {
            return;
        }
        String safeCategory = category == null || category.isEmpty() ? "custom" : trim(category, 64);
        String safeLabel = trim(label, 512);

        MarkerSink current = sink;
        if (current != null) {
            try {
                current.mark(safeCategory, safeLabel);
                return;
            } catch (Throwable ignored) {
                // fall through to the Bukkit bridge
            }
        }

        tryInvokeBukkitBridge(safeCategory, safeLabel);
    }

    /**
     * Returns whether a sink is directly installed in this classloader.
     *
     * @return true if a local sink is installed
     */
    public static boolean isAvailable() {
        return sink != null;
    }

    private static void tryInvokeBukkitBridge(String category, String label) {
        try {
            Class<?> bukkit = Class.forName("org.bukkit.Bukkit");
            Object pluginManager = bukkit.getMethod("getPluginManager").invoke(null);
            Object plugin = pluginManager.getClass().getMethod("getPlugin", String.class).invoke(pluginManager, "spark");
            if (plugin == null) {
                return;
            }
            plugin.getClass().getMethod("addDeepMarker", String.class, String.class).invoke(plugin, category, label);
        } catch (Throwable ignored) {
            // not running on Bukkit, or spark is not installed
        }
    }

    private static String trim(String value, int maxLength) {
        return value.length() <= maxLength ? value : value.substring(0, maxLength);
    }

    private SparkProfiler() {
        throw new AssertionError();
    }
}
