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
import java.util.Map;

/**
 * Platform hooks needed by the deep profile collector. All methods are safe to
 * call from spark-common; platform implementations decide how they are scheduled.
 */
public interface DeepPlatformBridge {

    DeepPlatformBridge NO_OP = new DeepPlatformBridge() {
        @Override
        public void startWorldTracking(WorldEventListener listener) {
        }

        @Override
        public void stopWorldTracking() {
        }

        @Override
        public List<DeepWorldSnapshot> snapshotWorlds(boolean includeEntityTypes) {
            return Collections.emptyList();
        }

        @Override
        public Map<String, String> collectServerSettings() {
            return Collections.emptyMap();
        }

        @Override
        public Map<String, String> collectConfigHashes() {
            return Collections.emptyMap();
        }

        @Override
        public String collectCombinedConfigHash() {
            return "";
        }

        @Override
        public JvmEventRecorder createJvmEventRecorder() {
            return null;
        }
    };

    /**
     * Starts forwarding world/entity/chunk events to the listener. Calls are made
     * on the server main thread. Must be paired with {@link #stopWorldTracking()}.
     */
    void startWorldTracking(WorldEventListener listener);

    void stopWorldTracking();

    /**
     * Captures worlds on the calling thread (intended to be called from a main-thread
     * tick callback). When {@code includeEntityTypes} is false implementations may
     * skip the (more expensive) per-type entity iteration.
     */
    List<DeepWorldSnapshot> snapshotWorlds(boolean includeEntityTypes);

    /** Effective key server settings (view/simulation distance, spawn limits, ...). */
    Map<String, String> collectServerSettings();

    /** File-only settings. Only called during preparation, never from a tick. */
    default Map<String, String> collectFileSettings(Map<String, String> hashes) {
        return Collections.emptyMap();
    }

    default String collectCombinedConfigHash(Map<String, String> hashes) {
        return collectCombinedConfigHash();
    }

    /** Per-file SHA-256 hashes of the server configuration files. */
    Map<String, String> collectConfigHashes();

    /** Combined SHA-256 over the individual config file hashes. */
    String collectCombinedConfigHash();

    /** Starts a JFR/other JVM event recorder for this profile, or returns null. */
    JvmEventRecorder createJvmEventRecorder();

    interface WorldEventListener {
        void onChunkLoad(String world);

        void onChunkUnload(String world);

        void onEntitySpawn(String world, String entityType);

        void onEntityRemove(String world, String entityType);

        void onWorldSave(String world);

        void onPlayerJoin(String world, String playerName);

        void onPlayerQuit(String world, String playerName);
    }

    interface JvmEventRecorder {
        void start();

        DeepJvmEvents stopAndCollect();

        void cancel();
    }
}
