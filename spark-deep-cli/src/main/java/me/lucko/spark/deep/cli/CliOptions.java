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

package me.lucko.spark.deep.cli;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class CliOptions {
    private final Map<String, List<String>> values = new LinkedHashMap<>();
    private final List<String> positionals = new ArrayList<>();

    static CliOptions parse(String[] args, int from) {
        CliOptions options = new CliOptions();
        for (int i = from; i < args.length; i++) {
            String arg = args[i];
            if (arg.startsWith("--")) {
                String key = arg.substring(2);
                String value = "true";
                int eq = key.indexOf('=');
                if (eq >= 0) {
                    value = key.substring(eq + 1);
                    key = key.substring(0, eq);
                } else if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                    value = args[++i];
                }
                options.values.computeIfAbsent(key.toLowerCase(java.util.Locale.ROOT), k -> new ArrayList<>()).add(value);
            } else {
                options.positionals.add(arg);
            }
        }
        return options;
    }

    boolean has(String key) {
        return this.values.containsKey(key.toLowerCase(java.util.Locale.ROOT));
    }

    String get(String key, String def) {
        List<String> list = this.values.get(key.toLowerCase(java.util.Locale.ROOT));
        return list == null || list.isEmpty() ? def : list.get(list.size() - 1);
    }

    String require(String key) {
        String value = get(key, null);
        if (value == null) {
            throw new CliException("missing --" + key);
        }
        return value;
    }

    int getInt(String key, int def) {
        String value = get(key, null);
        if (value == null) {
            return def;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new CliException("invalid integer for --" + key + ": " + value);
        }
    }

    long getLong(String key, long def) {
        String value = get(key, null);
        if (value == null) {
            return def;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new CliException("invalid number for --" + key + ": " + value);
        }
    }

    double getDouble(String key, double def) {
        String value = get(key, null);
        if (value == null) {
            return def;
        }
        try {
            return Double.parseDouble(value.trim());
        } catch (NumberFormatException e) {
            throw new CliException("invalid number for --" + key + ": " + value);
        }
    }

    List<String> positionals() {
        return this.positionals;
    }
}
