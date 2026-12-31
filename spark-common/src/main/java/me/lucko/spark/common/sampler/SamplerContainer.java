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

import java.util.function.Supplier;

/**
 * Serializes ownership of the process-wide profiler. Tick callbacks only read
 * the volatile reference and never acquire the lifecycle lock.
 */
public class SamplerContainer implements AutoCloseable {
    private volatile Sampler active;
    private boolean closed;
    private boolean resumeBackground;
    private long generation;

    public Sampler getActiveSampler() {
        return this.active;
    }

    public synchronized boolean startIfIdle(Supplier<Sampler> start) {
        if (this.closed || this.active != null) {
            return false;
        }
        this.generation++;
        this.active = start.get();
        this.resumeBackground = this.active.isRunningInBackground();
        return true;
    }

    public synchronized Sampler startForeground(Sampler expected, Supplier<Sampler> start, Runnable restore) {
        if (this.closed || this.active != expected || (expected != null && !expected.isRunningInBackground())) {
            throw new IllegalStateException("Active profiler changed while starting");
        }
        this.generation++;
        this.active = null;
        this.resumeBackground = expected != null;
        try {
            if (expected != null) {
                expected.stop(true);
            }
            this.active = start.get();
            return this.active;
        } catch (RuntimeException | Error failure) {
            if (this.resumeBackground) {
                restore.run();
            }
            throw failure;
        }
    }

    /**
     * Only the owner of this exact sampler can export. A later start, even one
     * already cancelled by the time export returns, invalidates the restart.
     */
    public boolean finish(Sampler expected, boolean cancel, Runnable export, Runnable restore) {
        long ticket = -1;
        boolean resume = false;
        try {
            synchronized (this) {
                if (this.closed || expected == null || this.active != expected) {
                    return false;
                }
                ticket = ++this.generation;
                resume = this.resumeBackground && !cancel;
                this.active = null;
                expected.stop(cancel);
            }
            if (!cancel) {
                export.run();
            }
            return true;
        } finally {
            if (resume) {
                synchronized (this) {
                    if (!this.closed && this.active == null && ticket == this.generation) {
                        restore.run();
                    }
                }
            }
        }
    }

    @Override
    public synchronized void close() {
        this.closed = true;
        Sampler sampler = this.active;
        this.active = null;
        if (sampler != null) {
            sampler.stop(true);
        }
    }
}
