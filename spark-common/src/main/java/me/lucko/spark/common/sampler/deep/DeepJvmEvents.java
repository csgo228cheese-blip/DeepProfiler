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

import java.util.Collections;
import java.util.List;

/**
 * JVM-wide events (safepoints, JIT compilations) recorded independently of
 * the profiled thread filter.
 */
public final class DeepJvmEvents {
    public static final DeepJvmEvents EMPTY = new DeepJvmEvents(Collections.emptyList(), Collections.emptyList());

    private final List<SafepointData> safepoints;
    private final List<CompileData> compilations;

    public DeepJvmEvents(List<SafepointData> safepoints, List<CompileData> compilations) {
        this.safepoints = Collections.unmodifiableList(safepoints);
        this.compilations = Collections.unmodifiableList(compilations);
    }

    public List<SafepointData> safepoints() {
        return this.safepoints;
    }

    public List<CompileData> compilations() {
        return this.compilations;
    }

    public static final class SafepointData {
        private final long startWallTimeMs;
        private final long durationNanos;
        private final String operation;

        public SafepointData(long startWallTimeMs, long durationNanos, String operation) {
            this.startWallTimeMs = startWallTimeMs;
            this.durationNanos = durationNanos;
            this.operation = operation == null ? "" : operation;
        }

        public long startWallTimeMs() {
            return this.startWallTimeMs;
        }

        public long durationNanos() {
            return this.durationNanos;
        }

        public String operation() {
            return this.operation;
        }
    }

    public static final class CompileData {
        private final long startWallTimeMs;
        private final long durationNanos;
        private final String method;
        private final long codeSizeBytes;
        private final boolean succeeded;

        public CompileData(long startWallTimeMs, long durationNanos, String method, long codeSizeBytes, boolean succeeded) {
            this.startWallTimeMs = startWallTimeMs;
            this.durationNanos = durationNanos;
            this.method = method == null ? "" : method;
            this.codeSizeBytes = codeSizeBytes;
            this.succeeded = succeeded;
        }

        public long startWallTimeMs() {
            return this.startWallTimeMs;
        }

        public long durationNanos() {
            return this.durationNanos;
        }

        public String method() {
            return this.method;
        }

        public long codeSizeBytes() {
            return this.codeSizeBytes;
        }

        public boolean succeeded() {
            return this.succeeded;
        }
    }
}
