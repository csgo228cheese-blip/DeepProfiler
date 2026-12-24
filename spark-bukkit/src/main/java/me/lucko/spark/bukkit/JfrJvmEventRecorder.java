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

package me.lucko.spark.bukkit;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedMethod;
import jdk.jfr.consumer.RecordingFile;
import me.lucko.spark.common.sampler.deep.DeepJvmEvents;
import me.lucko.spark.common.sampler.deep.DeepPlatformBridge;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Records JVM-wide safepoint and JIT compilation events through the Java 25
 * Flight Recorder API. Only the two needed events are enabled, so the recording
 * has negligible overhead and is independent of the async-profiler job.
 */
final class JfrJvmEventRecorder implements DeepPlatformBridge.JvmEventRecorder {

    /** Rolling window kept for background/auto-capture samplers. */
    private static final Duration MAX_AGE = Duration.ofSeconds(60);
    private static final long MAX_SIZE = 32L * 1024L * 1024L;

    private Recording recording;
    private Path file;
    private boolean started;

    @Override
    public void start() {
        if (this.started) {
            return;
        }
        try {
            Path path = Files.createTempFile("spark-deep-jvm-", ".jfr");
            Files.deleteIfExists(path);
            Recording r = new Recording();
            r.setName("spark-deep-jvm");
            r.setDestination(path);
            // Bound background recordings: JFR discards chunks older than 60 s
            // or beyond 32 MiB, so a long-running server keeps only the recent
            // pre-trigger window while auto-capture can export it.
            r.setMaxAge(MAX_AGE);
            r.setMaxSize(MAX_SIZE);
            r.enable("jdk.SafepointBegin").withThreshold(Duration.ZERO);
            r.enable("jdk.Compilation").withThreshold(Duration.ZERO);
            r.start();
            this.recording = r;
            this.file = path;
            this.started = true;
        } catch (IOException e) {
            throw new RuntimeException("Failed to create temporary JFR recording file", e);
        }
    }

    @Override
    public DeepJvmEvents stopAndCollect() {
        if (!this.started) {
            return DeepJvmEvents.EMPTY;
        }
        this.started = false;
        Recording r = this.recording;
        this.recording = null;
        Path path = this.file;
        this.file = null;
        if (r == null || path == null) {
            return DeepJvmEvents.EMPTY;
        }

        try {
            r.stop();
            r.close();

            List<DeepJvmEvents.SafepointData> safepoints = new ArrayList<>();
            List<DeepJvmEvents.CompileData> compilations = new ArrayList<>();
            try (RecordingFile rf = new RecordingFile(path)) {
                while (rf.hasMoreEvents()) {
                    RecordedEvent event = rf.readEvent();
                    String type = event.getEventType().getName();
                    if ("jdk.SafepointBegin".equals(type)) {
                        long startWall = event.getStartTime().toEpochMilli();
                        long durationNanos = event.getDuration().toNanos();
                        if (durationNanos <= 0 && event.hasField("duration")) {
                            durationNanos = event.getDuration("duration").toNanos();
                        }
                        String operation = event.hasField("operation") ? event.getString("operation") : "safepoint";
                        safepoints.add(new DeepJvmEvents.SafepointData(startWall, Math.max(0L, durationNanos),
                                operation == null ? "safepoint" : operation));
                    } else if ("jdk.Compilation".equals(type)) {
                        long startWall = event.getStartTime().toEpochMilli();
                        long durationNanos = event.getDuration().toNanos();
                        String method = "";
                        if (event.hasField("method")) {
                            RecordedMethod m = event.getValue("method");
                            if (m != null) {
                                String className = m.getType() == null ? "" : m.getType().getName();
                                method = className + "." + m.getName();
                            }
                        }
                        long codeSize = event.hasField("codeSize") ? event.getLong("codeSize") : 0L;
                        boolean succeeded = !event.hasField("succeded") || event.getBoolean("succeded");
                        compilations.add(new DeepJvmEvents.CompileData(startWall, Math.max(0L, durationNanos),
                                method, Math.max(0L, codeSize), succeeded));
                    }
                }
            }
            Collections.sort(safepoints, (a, b) -> Long.compare(a.startWallTimeMs(), b.startWallTimeMs()));
            Collections.sort(compilations, (a, b) -> Long.compare(a.startWallTimeMs(), b.startWallTimeMs()));
            return new DeepJvmEvents(safepoints, compilations);
        } catch (IOException | RuntimeException e) {
            throw new RuntimeException("Failed to read JFR deep JVM events", e);
        } finally {
            try {
                r.close();
            } catch (RuntimeException ignored) {
                // already closed
            }
            try {
                Files.deleteIfExists(path);
            } catch (IOException ignored) {
                // best-effort cleanup of temporary JFR file
            }
        }
    }

    @Override
    public void cancel() {
        if (!this.started) {
            return;
        }
        this.started = false;
        Recording r = this.recording;
        this.recording = null;
        Path path = this.file;
        this.file = null;
        if (r != null) {
            try {
                r.stop();
            } catch (RuntimeException ignored) {
                // stopping an already stopped recording
            }
            try {
                r.close();
            } catch (RuntimeException ignored) {
                // already closed
            }
        }
        if (path != null) {
            try {
                Files.deleteIfExists(path);
            } catch (IOException ignored) {
                // best-effort cleanup
            }
        }
    }
}
