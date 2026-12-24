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

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ThreadDumperFilteredTest {

    @Test
    public void testNoFiltersReturnsSameInstance() {
        ThreadDumper base = ThreadDumper.ALL;
        assertSame(base, ThreadDumper.Filtered.wrap(base, Collections.emptySet(), Collections.emptySet()));
    }

    @Test
    public void testIncludeAndExclude() {
        Set<String> include = new HashSet<>();
        include.add("Netty.*");
        include.add("Server.*");
        Set<String> exclude = new HashSet<>();
        exclude.add(".*Worker.*");
        ThreadDumper dumper = ThreadDumper.Filtered.wrap(ThreadDumper.ALL, include, exclude);

        assertTrue(dumper.isThreadIncluded(1, "Server thread"));
        assertTrue(dumper.isThreadIncluded(2, "Netty Epoll Server IO #1"));
        assertFalse(dumper.isThreadIncluded(3, "Netty Worker #2"));
        assertFalse(dumper.isThreadIncluded(4, "GC Thread#0"));
    }

    @Test
    public void testExcludeOnly() {
        Set<String> exclude = new HashSet<>();
        exclude.add("Netty.*");
        ThreadDumper dumper = ThreadDumper.Filtered.wrap(ThreadDumper.ALL, Collections.emptySet(), exclude);
        assertTrue(dumper.isThreadIncluded(1, "Server thread"));
        assertFalse(dumper.isThreadIncluded(2, "Netty Epoll Server IO #1"));
    }
}
