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

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Immutable point-in-time snapshot of one world, captured on the server thread.
 */
public final class DeepWorldSnapshot {
    private final String name;
    private final String environment;
    private final int players;
    private final int entities;
    private final int tileEntities;
    private final int chunks;
    private final Map<String, Integer> entityTypes;
    private final List<String> playerNames;

    public DeepWorldSnapshot(String name, String environment, int players, int entities, int tileEntities, int chunks,
                             Map<String, Integer> entityTypes, List<String> playerNames) {
        this.name = name;
        this.environment = environment;
        this.players = players;
        this.entities = entities;
        this.tileEntities = tileEntities;
        this.chunks = chunks;
        this.entityTypes = entityTypes.isEmpty() ? Collections.emptyMap() :
                Collections.unmodifiableMap(new LinkedHashMap<>(entityTypes));
        this.playerNames = playerNames.isEmpty() ? Collections.emptyList() :
                Collections.unmodifiableList(new ArrayList<>(playerNames));
    }

    public static DeepWorldSnapshot counts(String name, String environment, int players, int entities,
                                           int tileEntities, int chunks) {
        return new DeepWorldSnapshot(name, environment, players, entities, tileEntities, chunks,
                Collections.emptyMap(), Collections.emptyList());
    }

    public String name() {
        return this.name;
    }

    public String environment() {
        return this.environment;
    }

    public int players() {
        return this.players;
    }

    public int entities() {
        return this.entities;
    }

    public int tileEntities() {
        return this.tileEntities;
    }

    public int chunks() {
        return this.chunks;
    }

    public Map<String, Integer> entityTypes() {
        return this.entityTypes;
    }

    public List<String> playerNames() {
        return this.playerNames;
    }
}
