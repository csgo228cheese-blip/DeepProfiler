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

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class RollingAverageTest {

    @Test
    public void testMean() {
        RollingAverage ra = new RollingAverage(3);
        ra.add(BigDecimal.valueOf(1));
        ra.add(BigDecimal.valueOf(2));
        ra.add(BigDecimal.valueOf(3));

        assertEquals(2, ra.mean());
        ra.add(BigDecimal.valueOf(4));
        assertEquals(3, ra.mean());
        ra.add(BigDecimal.valueOf(5));
        assertEquals(4, ra.mean());
        ra.add(BigDecimal.valueOf(6));
        assertEquals(5, ra.mean());
    }

    @Test
    public void testMax() {
        RollingAverage ra = new RollingAverage(3);
        ra.add(BigDecimal.valueOf(1));
        ra.add(BigDecimal.valueOf(2));
        ra.add(BigDecimal.valueOf(3));

        assertEquals(3, ra.max());
    }

    @Test
    public void testMin() {
        RollingAverage ra = new RollingAverage(3);
        ra.add(BigDecimal.valueOf(1));
        ra.add(BigDecimal.valueOf(2));
        ra.add(BigDecimal.valueOf(3));

        assertEquals(1, ra.min());
    }

    @Test
    public void testPercentile() {
        RollingAverage ra = new RollingAverage(3);
        ra.add(BigDecimal.valueOf(1));
        ra.add(BigDecimal.valueOf(2));
        ra.add(BigDecimal.valueOf(3));

        assertEquals(1, ra.percentile(0));
        assertEquals(2, ra.percentile(0.25));
        assertEquals(2, ra.percentile(0.5));
        assertEquals(3, ra.percentile(0.75));
        assertEquals(3, ra.percentile(1));
    }

    @Test
    public void testToImmutableList() {
        RollingAverage ra = new RollingAverage(3);
        ra.add(BigDecimal.valueOf(1));
        ra.add(BigDecimal.valueOf(2));
        ra.add(BigDecimal.valueOf(3));

        ImmutableDoubleAverageInfo immutable = ra.toImmutable();
        assertEquals(2, immutable.mean());

        // ra changes, but immutable does not
        ra.add(BigDecimal.valueOf(4));
        assertEquals(3, ra.mean());
        assertEquals(2, immutable.mean());
    }


    @Test
    void compareSnapshotsAcrossWindowWraps() {
        RollingAverage rolling = new RollingAverage(37);
        java.util.List<BigDecimal> reference = new java.util.ArrayList<>();
        java.util.Random random = new java.util.Random(91);
        for (int i = 0; i < 1000; i++) {
            BigDecimal n = BigDecimal.valueOf(random.nextInt(1000) - 500, i % 5);
            rolling.add(n);
            reference.add(n);
            if (reference.size() > 37) {
                reference.remove(0);
            }
            BigDecimal[] sorted = reference.stream().sorted().toArray(BigDecimal[]::new);
            int last = sorted.length - 1;
            ImmutableDoubleAverageInfo snapshot = rolling.toImmutable();
            assertEquals(reference.stream().reduce(BigDecimal.ZERO, BigDecimal::add)
                    .divide(BigDecimal.valueOf(sorted.length), 30, java.math.RoundingMode.HALF_UP).doubleValue(), snapshot.mean());
            assertEquals(sorted[0].doubleValue(), snapshot.min());
            assertEquals(sorted[last].doubleValue(), snapshot.max());
            assertEquals(sorted[(int) Math.ceil(last * 0.5)].doubleValue(), snapshot.median());
            assertEquals(sorted[(int) Math.ceil(last * 0.95)].doubleValue(), snapshot.percentile95th());
        }
    }
}
