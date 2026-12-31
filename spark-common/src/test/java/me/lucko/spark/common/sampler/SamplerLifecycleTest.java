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
import me.lucko.spark.test.plugin.TestSparkPlugin;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class SamplerLifecycleTest {
    private Sampler start(TestSparkPlugin plugin, boolean background) {
        SamplerBuilder builder = new SamplerBuilder()
                .threadDumper(new ThreadDumper.Specific(Thread.currentThread()))
                .samplingInterval(5)
                .deepConfig(DeepProfileConfig.defaults().enabled(false))
                .forceJavaSampler(true)
                .background(background);
        if (!background) {
            builder.completeAfter(5, TimeUnit.MILLISECONDS);
        }
        return builder.start(plugin.platform());
    }

    @Test
    void raceTimeoutAgainstManualStop(@TempDir Path directory) throws Exception {
        try (TestSparkPlugin plugin = new TestSparkPlugin(directory)) {
            SamplerContainer container = plugin.platform().getSamplerContainer();
            AtomicInteger exports = new AtomicInteger();
            AtomicInteger restarts = new AtomicInteger();
            Runnable restore = () -> {
                assertTrue(container.startIfIdle(() -> start(plugin, true)));
                restarts.incrementAndGet();
            };
            assertTrue(container.startIfIdle(() -> start(plugin, true)));
            for (int i = 0; i < 100; i++) {
                Sampler sampler = container.startForeground(container.getActiveSampler(), () -> start(plugin, false), restore);
                Runnable finish = () -> container.finish(sampler, false, exports::incrementAndGet, restore);
                CompletableFuture<Void> timeout = sampler.getFuture().thenRunAsync(finish);
                if (i % 3 == 0) {
                    timeout.get(5, TimeUnit.SECONDS);
                } else if (i % 3 == 1) {
                    Thread.sleep(5);
                }
                finish.run();
                if (sampler.getFuture().isDone()) {
                    timeout.get(5, TimeUnit.SECONDS);
                }
                assertEquals(i + 1, exports.get());
                assertEquals(i + 1, restarts.get());
                assertTrue(container.getActiveSampler().isRunningInBackground());
                assertFalse(container.finish(sampler, true, () -> fail(), () -> fail()));
            }
        }
    }

    @Test
    void restartOnlyAfterOwnedExport(@TempDir Path directory) {
        try (TestSparkPlugin plugin = new TestSparkPlugin(directory)) {
            SamplerContainer container = plugin.platform().getSamplerContainer();
            Runnable restore = () -> assertTrue(container.startIfIdle(() -> start(plugin, true)));
            restore.run();
            Sampler sampler = container.startForeground(container.getActiveSampler(), () -> start(plugin, false), restore);
            assertThrows(IllegalArgumentException.class, () -> container.finish(sampler, false, () -> {
                throw new IllegalArgumentException("export failed");
            }, restore));
            assertTrue(container.getActiveSampler().isRunningInBackground());
            container.finish(container.getActiveSampler(), false, () -> {
                restore.run();
                container.finish(container.getActiveSampler(), true, () -> fail(), () -> fail());
            }, () -> fail("stale export restarted background"));
            assertNull(container.getActiveSampler());
            Sampler manual = container.startForeground(null, () -> start(plugin, false), restore);
            container.finish(manual, false, () -> {}, () -> fail("no previous background"));
            restore.run();
            container.finish(container.getActiveSampler(), false, container::close, () -> fail("closed"));
            assertFalse(container.startIfIdle(() -> fail("closed")));
        }
    }

    @Test
    void nativeManualStopDisarmsTimeout(@TempDir Path directory) throws Exception {
        assumeTrue(System.getProperty("os.name").equals("Linux"));
        try (TestSparkPlugin plugin = new TestSparkPlugin(directory)) {
            Sampler sampler = new SamplerBuilder()
                    .threadDumper(new ThreadDumper.Specific(Thread.currentThread()))
                    .samplingInterval(5)
                    .completeAfter(2, TimeUnit.SECONDS)
                    .start(plugin.platform());
            assertEquals(SamplerType.ASYNC, sampler.getType());
            sampler.stop(false);
            sampler.stop(false);
            Thread.sleep(2100);
            assertFalse(sampler.getFuture().isDone(), "manual stop triggered timeout export");
        }
    }
}
