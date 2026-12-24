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

package me.lucko.spark.common.sampler;

import me.lucko.spark.common.sampler.deep.DeepProfileConfig;

/**
 * Base settings for all samplers
 */
public class SamplerSettings {

    private final int interval; // microseconds or bytes depending on the mode
    private final ThreadDumper threadDumper;
    private final ThreadGrouper threadGrouper;
    private final long autoEndTime;
    private final boolean runningInBackground;
    private final boolean ignoreSleeping;
    private final DeepProfileConfig deepConfig;
    private final String executionEvent;
    private final boolean allocLiveOnly;
    private final int onlyTicksOver;

    public SamplerSettings(int interval, ThreadDumper threadDumper, ThreadGrouper threadGrouper, long autoEndTime, boolean runningInBackground, boolean ignoreSleeping) {
        this(interval, threadDumper, threadGrouper, autoEndTime, runningInBackground, ignoreSleeping,
                DeepProfileConfig.defaults(), "wall", false, -1);
    }

    public SamplerSettings(int interval, ThreadDumper threadDumper, ThreadGrouper threadGrouper, long autoEndTime, boolean runningInBackground, boolean ignoreSleeping, DeepProfileConfig deepConfig) {
        this(interval, threadDumper, threadGrouper, autoEndTime, runningInBackground, ignoreSleeping,
                deepConfig, "wall", false, -1);
    }

    public SamplerSettings(int interval, ThreadDumper threadDumper, ThreadGrouper threadGrouper, long autoEndTime,
                           boolean runningInBackground, boolean ignoreSleeping, DeepProfileConfig deepConfig,
                           String executionEvent, boolean allocLiveOnly, int onlyTicksOver) {
        this.interval = interval;
        this.threadDumper = threadDumper;
        this.threadGrouper = threadGrouper;
        this.autoEndTime = autoEndTime;
        this.runningInBackground = runningInBackground;
        this.ignoreSleeping = ignoreSleeping;
        this.deepConfig = deepConfig == null ? DeepProfileConfig.defaults() : deepConfig;
        this.executionEvent = executionEvent == null ? "wall" : executionEvent;
        this.allocLiveOnly = allocLiveOnly;
        this.onlyTicksOver = onlyTicksOver;
    }

    public int interval() {
        return this.interval;
    }

    public ThreadDumper threadDumper() {
        return this.threadDumper;
    }

    public ThreadGrouper threadGrouper() {
        return this.threadGrouper;
    }

    public long autoEndTime() {
        return this.autoEndTime;
    }

    public boolean runningInBackground() {
        return this.runningInBackground;
    }

    public boolean ignoreSleeping() {
        return this.ignoreSleeping;
    }

    public DeepProfileConfig deepConfig() {
        return this.deepConfig;
    }

    public String executionEvent() {
        return this.executionEvent;
    }

    public boolean allocLiveOnly() {
        return this.allocLiveOnly;
    }

    public int onlyTicksOver() {
        return this.onlyTicksOver;
    }
}
