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

/**
 * Effective configuration for one deep-profile collection session.
 */
public final class DeepProfileConfig {

    public static final int DEFAULT_SLOW_TICK_THRESHOLD_MS = 50;
    public static final int DEFAULT_SPIKE_THRESHOLD_MS = 100;
    public static final int DEFAULT_SPIKE_PREROLL_TICKS = 100;
    public static final int DEFAULT_SPIKE_BURST_DURATION_MS = 2000;
    public static final int DEFAULT_SPIKE_BURST_INTERVAL_MS = 5;
    public static final int DEFAULT_DEEP_RESOLUTION_MS = 1000;
    public static final int DEFAULT_WORLD_SAMPLE_INTERVAL_TICKS = 20;
    public static final int DEFAULT_WORLD_SNAPSHOT_INTERVAL_TICKS = 600;
    public static final int DEFAULT_MAX_SLOW_TICK_SAMPLES = 500;
    public static final int DEFAULT_MAX_SPIKE_BURST_SAMPLES = 2000;
    public static final int DEFAULT_MAX_SAMPLE_ENTRIES_PER_BUCKET = 4000;
    public static final int DEFAULT_MAX_SPIKE_CAPTURES = 100;
    public static final int DEFAULT_MAX_SLOW_TICKS = 1000;

    private boolean enabled = true;
    private int slowTickThresholdMs = DEFAULT_SLOW_TICK_THRESHOLD_MS;
    private int spikeThresholdMs = DEFAULT_SPIKE_THRESHOLD_MS;
    private int spikePreRollTicks = DEFAULT_SPIKE_PREROLL_TICKS;
    private boolean spikeBurstEnabled = true;
    private int spikeBurstDurationMs = DEFAULT_SPIKE_BURST_DURATION_MS;
    private int spikeBurstIntervalMs = DEFAULT_SPIKE_BURST_INTERVAL_MS;
    private int deepResolutionMs = DEFAULT_DEEP_RESOLUTION_MS;
    private String sourceTag = "";
    private String launchReason = "manual";
    private String executionEvent = "wall";
    private int worldSampleIntervalTicks = DEFAULT_WORLD_SAMPLE_INTERVAL_TICKS;
    private int worldSnapshotIntervalTicks = DEFAULT_WORLD_SNAPSHOT_INTERVAL_TICKS;
    private int maxSlowTickSamples = DEFAULT_MAX_SLOW_TICK_SAMPLES;
    private int maxSpikeBurstSamples = DEFAULT_MAX_SPIKE_BURST_SAMPLES;
    private int maxSampleEntriesPerBucket = DEFAULT_MAX_SAMPLE_ENTRIES_PER_BUCKET;
    private int maxSpikeCaptures = DEFAULT_MAX_SPIKE_CAPTURES;
    private int maxSlowTicks = DEFAULT_MAX_SLOW_TICKS;
    private boolean slowTickSamples = true;
    private boolean worldTracking = true;
    private boolean jvmEvents = true;
    private boolean markerSink = true;
    private java.util.List<String> threadInclude = java.util.Collections.emptyList();
    private java.util.List<String> threadExclude = java.util.Collections.emptyList();

    public static DeepProfileConfig defaults() {
        return new DeepProfileConfig();
    }

    public DeepProfileConfig copy() {
        DeepProfileConfig copy = new DeepProfileConfig();
        copy.enabled = this.enabled;
        copy.slowTickThresholdMs = this.slowTickThresholdMs;
        copy.spikeThresholdMs = this.spikeThresholdMs;
        copy.spikePreRollTicks = this.spikePreRollTicks;
        copy.spikeBurstEnabled = this.spikeBurstEnabled;
        copy.spikeBurstDurationMs = this.spikeBurstDurationMs;
        copy.spikeBurstIntervalMs = this.spikeBurstIntervalMs;
        copy.deepResolutionMs = this.deepResolutionMs;
        copy.sourceTag = this.sourceTag;
        copy.launchReason = this.launchReason;
        copy.executionEvent = this.executionEvent;
        copy.worldSampleIntervalTicks = this.worldSampleIntervalTicks;
        copy.worldSnapshotIntervalTicks = this.worldSnapshotIntervalTicks;
        copy.maxSlowTickSamples = this.maxSlowTickSamples;
        copy.maxSpikeBurstSamples = this.maxSpikeBurstSamples;
        copy.maxSampleEntriesPerBucket = this.maxSampleEntriesPerBucket;
        copy.maxSpikeCaptures = this.maxSpikeCaptures;
        copy.maxSlowTicks = this.maxSlowTicks;
        copy.slowTickSamples = this.slowTickSamples;
        copy.worldTracking = this.worldTracking;
        copy.jvmEvents = this.jvmEvents;
        copy.markerSink = this.markerSink;
        copy.threadInclude = new java.util.ArrayList<>(this.threadInclude);
        copy.threadExclude = new java.util.ArrayList<>(this.threadExclude);
        return copy;
    }

    public java.util.List<String> threadInclude() {
        return java.util.Collections.unmodifiableList(this.threadInclude);
    }

    public DeepProfileConfig threadInclude(java.util.List<String> threadInclude) {
        this.threadInclude = threadInclude == null ? java.util.Collections.emptyList() : new java.util.ArrayList<>(threadInclude);
        return this;
    }

    public java.util.List<String> threadExclude() {
        return java.util.Collections.unmodifiableList(this.threadExclude);
    }

    public DeepProfileConfig threadExclude(java.util.List<String> threadExclude) {
        this.threadExclude = threadExclude == null ? java.util.Collections.emptyList() : new java.util.ArrayList<>(threadExclude);
        return this;
    }

    public boolean enabled() {
        return this.enabled;
    }

    public DeepProfileConfig enabled(boolean enabled) {
        this.enabled = enabled;
        return this;
    }

    public int slowTickThresholdMs() {
        return this.slowTickThresholdMs;
    }

    public DeepProfileConfig slowTickThresholdMs(int slowTickThresholdMs) {
        this.slowTickThresholdMs = Math.max(1, slowTickThresholdMs);
        return this;
    }

    public int spikeThresholdMs() {
        return this.spikeThresholdMs;
    }

    public DeepProfileConfig spikeThresholdMs(int spikeThresholdMs) {
        this.spikeThresholdMs = Math.max(1, spikeThresholdMs);
        return this;
    }

    public int spikePreRollTicks() {
        return this.spikePreRollTicks;
    }

    public DeepProfileConfig spikePreRollTicks(int spikePreRollTicks) {
        this.spikePreRollTicks = Math.max(1, spikePreRollTicks);
        return this;
    }

    public boolean spikeBurstEnabled() {
        return this.spikeBurstEnabled;
    }

    public DeepProfileConfig spikeBurstEnabled(boolean spikeBurstEnabled) {
        this.spikeBurstEnabled = spikeBurstEnabled;
        return this;
    }

    public int spikeBurstDurationMs() {
        return this.spikeBurstDurationMs;
    }

    public DeepProfileConfig spikeBurstDurationMs(int spikeBurstDurationMs) {
        this.spikeBurstDurationMs = Math.max(50, spikeBurstDurationMs);
        return this;
    }

    public int spikeBurstIntervalMs() {
        return this.spikeBurstIntervalMs;
    }

    public DeepProfileConfig spikeBurstIntervalMs(int spikeBurstIntervalMs) {
        this.spikeBurstIntervalMs = Math.max(1, spikeBurstIntervalMs);
        return this;
    }

    public int deepResolutionMs() {
        return this.deepResolutionMs;
    }

    public DeepProfileConfig deepResolutionMs(int deepResolutionMs) {
        this.deepResolutionMs = Math.max(50, deepResolutionMs);
        return this;
    }

    public String sourceTag() {
        return this.sourceTag;
    }

    public DeepProfileConfig sourceTag(String sourceTag) {
        this.sourceTag = sourceTag == null ? "" : sourceTag;
        return this;
    }

    public String launchReason() {
        return this.launchReason;
    }

    public DeepProfileConfig launchReason(String launchReason) {
        this.launchReason = launchReason == null || launchReason.isEmpty() ? "manual" : launchReason;
        return this;
    }

    public String executionEvent() {
        return this.executionEvent;
    }

    public DeepProfileConfig executionEvent(String executionEvent) {
        this.executionEvent = executionEvent == null ? "wall" : executionEvent;
        return this;
    }

    public int worldSampleIntervalTicks() {
        return this.worldSampleIntervalTicks;
    }

    public DeepProfileConfig worldSampleIntervalTicks(int worldSampleIntervalTicks) {
        this.worldSampleIntervalTicks = Math.max(1, worldSampleIntervalTicks);
        return this;
    }

    public int worldSnapshotIntervalTicks() {
        return this.worldSnapshotIntervalTicks;
    }

    public DeepProfileConfig worldSnapshotIntervalTicks(int worldSnapshotIntervalTicks) {
        this.worldSnapshotIntervalTicks = Math.max(20, worldSnapshotIntervalTicks);
        return this;
    }

    public int maxSlowTickSamples() {
        return this.maxSlowTickSamples;
    }

    public DeepProfileConfig maxSlowTickSamples(int maxSlowTickSamples) {
        this.maxSlowTickSamples = Math.max(1, maxSlowTickSamples);
        return this;
    }

    public int maxSpikeBurstSamples() {
        return this.maxSpikeBurstSamples;
    }

    public DeepProfileConfig maxSpikeBurstSamples(int maxSpikeBurstSamples) {
        this.maxSpikeBurstSamples = Math.max(1, maxSpikeBurstSamples);
        return this;
    }

    public int maxSampleEntriesPerBucket() {
        return this.maxSampleEntriesPerBucket;
    }

    public DeepProfileConfig maxSampleEntriesPerBucket(int maxSampleEntriesPerBucket) {
        this.maxSampleEntriesPerBucket = Math.max(1, maxSampleEntriesPerBucket);
        return this;
    }

    public int maxSpikeCaptures() {
        return this.maxSpikeCaptures;
    }

    public DeepProfileConfig maxSpikeCaptures(int maxSpikeCaptures) {
        this.maxSpikeCaptures = Math.max(1, maxSpikeCaptures);
        return this;
    }

    public int maxSlowTicks() {
        return this.maxSlowTicks;
    }

    public DeepProfileConfig maxSlowTicks(int maxSlowTicks) {
        this.maxSlowTicks = Math.max(1, maxSlowTicks);
        return this;
    }

    public boolean slowTickSamples() {
        return this.slowTickSamples;
    }

    public DeepProfileConfig slowTickSamples(boolean slowTickSamples) {
        this.slowTickSamples = slowTickSamples;
        return this;
    }

    public boolean worldTracking() {
        return this.worldTracking;
    }

    public DeepProfileConfig worldTracking(boolean worldTracking) {
        this.worldTracking = worldTracking;
        return this;
    }

    public boolean jvmEvents() {
        return this.jvmEvents;
    }

    public DeepProfileConfig jvmEvents(boolean jvmEvents) {
        this.jvmEvents = jvmEvents;
        return this;
    }

    public boolean markerSink() {
        return this.markerSink;
    }

    public DeepProfileConfig markerSink(boolean markerSink) {
        this.markerSink = markerSink;
        return this;
    }
}
