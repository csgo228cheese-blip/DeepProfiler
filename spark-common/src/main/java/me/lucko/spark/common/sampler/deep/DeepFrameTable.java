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

import me.lucko.spark.common.sampler.async.AsyncStackTraceElement;
import me.lucko.spark.proto.SparkDeepProtos;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Deduplicates stack frames referenced by deep sample entries.
 */
final class DeepFrameTable {
    private final Map<String, Integer> ids = new HashMap<>();
    private final List<SparkDeepProtos.Frame> frames = new ArrayList<>();

    synchronized int id(String className, String methodName, String methodDescription) {
        String cls = className == null ? "" : className;
        String method = methodName == null ? "" : methodName;
        String desc = methodDescription == null ? "" : methodDescription;

        String key = cls + '\0' + method + '\0' + desc;
        Integer existing = this.ids.get(key);
        if (existing != null) {
            return existing;
        }

        int id = this.frames.size();
        this.ids.put(key, id);
        this.frames.add(SparkDeepProtos.Frame.newBuilder()
                .setClassName(cls)
                .setMethodName(method)
                .setMethodDesc(desc)
                .build());
        return id;
    }

    synchronized int id(AsyncStackTraceElement element) {
        return id(element.getClassName(), element.getMethodName(), element.getMethodDescription());
    }

    synchronized int id(StackTraceElement element) {
        return id(element.getClassName(), element.getMethodName(), null);
    }

    synchronized int[] ids(AsyncStackTraceElement[] stack) {
        // ProfileSegment stacks are leaf -> root; deep data uses root -> leaf.
        int[] result = new int[stack.length];
        for (int i = 0; i < stack.length; i++) {
            result[stack.length - 1 - i] = id(stack[i]);
        }
        return result;
    }

    synchronized int[] ids(StackTraceElement[] stack) {
        // ThreadInfo.getStackTrace is leaf -> root as well.
        int[] result = new int[stack.length];
        for (int i = 0; i < stack.length; i++) {
            result[stack.length - 1 - i] = id(stack[i]);
        }
        return result;
    }

    synchronized List<SparkDeepProtos.Frame> snapshot() {
        return new ArrayList<>(this.frames);
    }

    synchronized int size() {
        return this.frames.size();
    }
}
