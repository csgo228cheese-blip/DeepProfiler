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

package me.lucko.spark.common.util;

import me.lucko.spark.api.statistic.misc.DoubleAverageInfo;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Arrays;
import java.util.concurrent.locks.StampedLock;

public class RollingAverage implements DoubleAverageInfo {

    private final StampedLock writers = new StampedLock();
    private final BigDecimal[] samples;
    private int next;
    private volatile Summary summary = new Summary(BigDecimal.ZERO, 0);

    public RollingAverage(int windowSize) {
        this.samples = new BigDecimal[windowSize];
    }

    public int getSamples() {
        return this.summary.count;
    }

    public void add(BigDecimal num) {
        if (this.samples.length == 0) {
            return;
        }
        long stamp = this.writers.writeLock();
        try {
            BigDecimal total = this.summary.total.add(num);
            BigDecimal removed = this.samples[this.next];
            if (removed != null) {
                total = total.subtract(removed);
            }
            this.samples[this.next] = num;
            this.next = (this.next + 1) % this.samples.length;
            this.summary = new Summary(total, Math.min(this.summary.count + 1, this.samples.length));
        } finally {
            this.writers.unlockWrite(stamp);
        }
    }

    // Readers never acquire a lock. Copy first, validate, then sort privately.
    private Snapshot snapshot() {
        for (;;) {
            long stamp = this.writers.tryOptimisticRead();
            if (stamp == 0L) {
                Thread.yield();
                continue;
            }
            Summary current = this.summary;
            BigDecimal[] copy = Arrays.copyOf(this.samples, current.count);
            if (this.writers.validate(stamp)) {
                return new Snapshot(current, copy);
            }
        }
    }

    @Override
    public double mean() {
        return this.summary.mean();
    }

    @Override
    public double max() {
        return snapshot().extreme(true);
    }

    @Override
    public double min() {
        return snapshot().extreme(false);
    }

    @Override
    public double percentile(double percentile) {
        if (percentile < 0 || percentile > 1) {
            throw new IllegalArgumentException("Invalid percentile " + percentile);
        }
        Snapshot snapshot = snapshot();
        Arrays.sort(snapshot.values);
        return snapshot.sortedPercentile(percentile);
    }

    public ImmutableDoubleAverageInfo toImmutable() {
        Snapshot snapshot = snapshot();
        Arrays.sort(snapshot.values);
        return new ImmutableDoubleAverageInfo(snapshot.summary.mean(),
                snapshot.sortedPercentile(1), snapshot.sortedPercentile(0),
                snapshot.sortedPercentile(0.5), snapshot.sortedPercentile(0.95));
    }

    private static final class Summary {
        final BigDecimal total;
        final int count;

        Summary(BigDecimal total, int count) {
            this.total = total;
            this.count = count;
        }

        double mean() {
            return this.count == 0 ? 0 : this.total.divide(BigDecimal.valueOf(this.count), 30, RoundingMode.HALF_UP).doubleValue();
        }
    }

    private static final class Snapshot {
        final Summary summary;
        final BigDecimal[] values;

        Snapshot(Summary summary, BigDecimal[] values) {
            this.summary = summary;
            this.values = values;
        }

        double extreme(boolean max) {
            BigDecimal result = null;
            for (BigDecimal value : this.values) {
                if (result == null || (max ? value.compareTo(result) > 0 : value.compareTo(result) < 0)) {
                    result = value;
                }
            }
            return result == null ? 0 : result.doubleValue();
        }

        double sortedPercentile(double percentile) {
            int rank = (int) Math.ceil(percentile * (this.values.length - 1));
            return this.values.length == 0 ? 0 : this.values[rank].doubleValue();
        }
    }
}
