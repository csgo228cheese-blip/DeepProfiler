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

import me.lucko.spark.common.sampler.deep.DeepPlatformBridge;
import me.lucko.spark.common.sampler.deep.DeepWorldSnapshot;
import org.bukkit.Bukkit;
import org.bukkit.World;
import org.bukkit.configuration.ConfigurationSection;
import org.bukkit.configuration.file.YamlConfiguration;
import org.bukkit.entity.Entity;
import org.bukkit.entity.EntityType;
import org.bukkit.entity.Player;
import org.bukkit.entity.SpawnCategory;
import org.bukkit.event.EventHandler;
import org.bukkit.event.EventPriority;
import org.bukkit.event.HandlerList;
import org.bukkit.event.Listener;
import org.bukkit.event.entity.EntityRemoveEvent;
import org.bukkit.event.entity.EntitySpawnEvent;
import org.bukkit.event.player.PlayerJoinEvent;
import org.bukkit.event.player.PlayerQuitEvent;
import org.bukkit.event.world.ChunkLoadEvent;
import org.bukkit.event.world.ChunkUnloadEvent;
import org.bukkit.event.world.WorldSaveEvent;
import org.bukkit.plugin.Plugin;
import org.bukkit.Server;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Bukkit/Paper implementation of the deep profiling platform hooks.
 */
final class BukkitDeepPlatformBridge implements DeepPlatformBridge, Listener {

    private static final String[] CONFIG_FILES = {
            "server.properties",
            "bukkit.yml",
            "spigot.yml",
            "config/paper-global.yml",
            "config/paper-world-defaults.yml"
    };
    private static final String[] SERVER_PROPERTY_KEYS = {
            "view-distance", "simulation-distance", "max-players", "online-mode",
            "entity-broadcast-range-percentage", "sync-chunk-writes", "spawn-protection",
            "difficulty", "gamemode", "level-name", "level-type", "max-world-size",
            "network-compression-threshold", "player-idle-timeout", "enable-command-block",
            "allow-flight", "pvp", "view-distance"
    };

    private final Plugin plugin;
    private volatile WorldEventListener listener;
    private boolean registered;
    private Map<String, String> settingsVersion;
    private Map<String, String> fileSettings;

    BukkitDeepPlatformBridge(Plugin plugin) {
        this.plugin = plugin;
    }

    @Override
    public void startWorldTracking(WorldEventListener listener) {
        this.listener = listener;
        synchronized (this) {
            if (!this.registered) {
                this.plugin.getServer().getPluginManager().registerEvents(this, this.plugin);
                this.registered = true;
            }
        }
    }

    @Override
    public void stopWorldTracking() {
        synchronized (this) {
            if (this.registered) {
                HandlerList.unregisterAll(this);
                this.registered = false;
            }
        }
        this.listener = null;
    }

    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    public void onChunkLoad(ChunkLoadEvent event) {
        WorldEventListener l = this.listener;
        if (l != null) {
            l.onChunkLoad(event.getWorld().getName());
        }
    }

    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    public void onChunkUnload(ChunkUnloadEvent event) {
        WorldEventListener l = this.listener;
        if (l != null) {
            l.onChunkUnload(event.getWorld().getName());
        }
    }

    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    public void onEntitySpawn(EntitySpawnEvent event) {
        WorldEventListener l = this.listener;
        if (l != null) {
            Entity entity = event.getEntity();
            if (entity != null && entity.getWorld() != null) {
                l.onEntitySpawn(entity.getWorld().getName(), entityType(entity));
            }
        }
    }

    @EventHandler(priority = EventPriority.MONITOR, ignoreCancelled = true)
    public void onEntityRemove(EntityRemoveEvent event) {
        WorldEventListener l = this.listener;
        if (l != null) {
            Entity entity = event.getEntity();
            if (entity != null && entity.getWorld() != null) {
                l.onEntityRemove(entity.getWorld().getName(), entityType(entity));
            }
        }
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onWorldSave(WorldSaveEvent event) {
        WorldEventListener l = this.listener;
        if (l != null) {
            l.onWorldSave(event.getWorld().getName());
        }
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onPlayerJoin(PlayerJoinEvent event) {
        WorldEventListener l = this.listener;
        if (l != null) {
            l.onPlayerJoin(event.getPlayer().getWorld().getName(), event.getPlayer().getName());
        }
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onPlayerQuit(PlayerQuitEvent event) {
        WorldEventListener l = this.listener;
        if (l != null) {
            l.onPlayerQuit(event.getPlayer().getWorld().getName(), event.getPlayer().getName());
        }
    }

    // Bounded by the EntityType enum. Never retain entities or worlds here.
    private static final Map<EntityType, String> TYPE_LABELS = new ConcurrentHashMap<>();

    private static String entityType(Entity entity) {
        EntityType type = entity.getType();
        String cached = TYPE_LABELS.get(type);
        if (cached != null) {
            return cached;
        }
        try {
            String label = type.getKey().toString();
            TYPE_LABELS.putIfAbsent(type, label);
            return label;
        } catch (Throwable t) {
            return type.name().toLowerCase(Locale.ROOT);
        }
    }

    @Override
    public List<DeepWorldSnapshot> snapshotWorlds(boolean includeEntityTypes) {
        Server server = this.plugin.getServer();
        List<DeepWorldSnapshot> result = new ArrayList<>();
        for (World world : server.getWorlds()) {
            try {
                if (!includeEntityTypes) {
                    // The count series consumes only scalar values. Avoid constructing
                    // CraftPlayer lists and looking up names on the periodic path.
                    result.add(DeepWorldSnapshot.counts(world.getName(), world.getEnvironment().name(),
                            world.getPlayerCount(), world.getEntityCount(), world.getTileEntityCount(),
                            world.getChunkCount()));
                    continue;
                }
                Map<String, Integer> types = new LinkedHashMap<>();
                for (Entity entity : world.getEntities()) {
                    if (entity == null) {
                        continue;
                    }
                    String key = entityType(entity);
                    Integer count = types.get(key);
                    types.put(key, count == null ? 1 : count + 1);
                }
                List<String> playerNames = new ArrayList<>();
                for (Player player : world.getPlayers()) {
                    playerNames.add(player.getName());
                }
                result.add(new DeepWorldSnapshot(
                        world.getName(),
                        world.getEnvironment().name(),
                        playerNames.size(),
                        world.getEntityCount(),
                        world.getTileEntityCount(),
                        world.getChunkCount(),
                        types,
                        playerNames
                ));
            } catch (Throwable t) {
                // a world can be in an odd state during unload; skip that world
            }
        }
        return result;
    }

    @Override
    public Map<String, String> collectServerSettings() {
        Server server = this.plugin.getServer();
        Map<String, String> out = new LinkedHashMap<>();

        put(out, "server.view_distance", server.getViewDistance());
        put(out, "server.simulation_distance", server.getSimulationDistance());
        put(out, "server.max_players", server.getMaxPlayers());
        put(out, "server.bukkit_version", server.getBukkitVersion());
        put(out, "server.version", server.getVersion());
        try {
            put(out, "server.minecraft_version", server.getMinecraftVersion());
        } catch (Throwable ignored) {
            // older/other server implementations may not expose this helper
        }
        for (SpawnCategory category : SpawnCategory.values()) {
            try {
                int limit = server.getSpawnLimit(category);
                if (limit >= 0) {
                    out.put("spawn_limit." + category.name().toLowerCase(Locale.ROOT), Integer.toString(limit));
                }
            } catch (Throwable ignored) {
                // category not supported by this server implementation
            }
        }
        for (World world : server.getWorlds()) {
            String prefix = "world." + world.getName() + ".";
            put(out, prefix + "view_distance", world.getViewDistance());
            put(out, prefix + "simulation_distance", world.getSimulationDistance());
            put(out, prefix + "environment", world.getEnvironment().name());
            for (SpawnCategory category : SpawnCategory.values()) {
                try {
                    out.put(prefix + "spawn_limit." + category.name().toLowerCase(Locale.ROOT),
                            Integer.toString(world.getSpawnLimit(category)));
                    out.put(prefix + "ticks_per." + category.name().toLowerCase(Locale.ROOT),
                            Long.toString(world.getTicksPerSpawns(category)));
                } catch (Throwable ignored) {
                    // category not supported
                }
            }
        }

        return out;
    }

    @Override
    public synchronized Map<String, String> collectFileSettings(Map<String, String> hashes) {
        if (hashes.equals(this.settingsVersion)) {
            return this.fileSettings;
        }
        Map<String, String> out = new LinkedHashMap<>();
        Path root = serverRoot();
        readServerProperties(root, out);
        readYamlSettings(root.resolve("bukkit.yml"), "bukkit.", out, null);
        readYamlSettings(root.resolve("config/paper-global.yml"), "paper.global.", out, PAPER_KEYS);
        readYamlSettings(root.resolve("config/paper-world-defaults.yml"), "paper.world_defaults.", out, PAPER_KEYS);
        // Do not reuse a parse across an edit that occurred during preparation.
        this.settingsVersion = hashes.equals(collectConfigHashes()) ? hashes : null;
        this.fileSettings = Collections.unmodifiableMap(out);
        return this.fileSettings;
    }

    private static final String[] PAPER_KEYS = {
            "spawn", "view-distance", "simulation-distance", "activation", "collision",
            "chunk-loading", "autosave", "tick", "random", "hopper", "despawn", "tracking",
            "max-entity", "mob-spawn", "all-chunks", "anti-xray", "max-auto-save", "misc"
    };

    private void readServerProperties(Path root, Map<String, String> out) {
        File file = root.resolve("server.properties").toFile();
        if (!file.isFile()) {
            return;
        }
        Properties properties = new Properties();
        try (InputStreamReader reader = new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8)) {
            properties.load(reader);
        } catch (IOException e) {
            return;
        }
        for (String key : SERVER_PROPERTY_KEYS) {
            String value = properties.getProperty(key);
            if (value != null) {
                out.put("server.properties." + key, value);
            }
        }
    }

    private void readYamlSettings(Path file, String prefix, Map<String, String> out, String[] keyFilter) {
        if (!Files.isRegularFile(file)) {
            return;
        }
        try {
            YamlConfiguration config = YamlConfiguration.loadConfiguration(file.toFile());
            int[] budget = {0};
            int[] cap = {200};
            for (String key : config.getKeys(false)) {
                if (keyFilter != null && !matchesFilter(key, keyFilter)) {
                    continue;
                }
                Object value = config.get(key);
                if (value instanceof ConfigurationSection) {
                    flattenSection(prefix + key + ".", (ConfigurationSection) value, out, 0, budget, cap, keyFilter);
                } else if (value != null) {
                    out.put(prefix + key, String.valueOf(value));
                    budget[0]++;
                }
            }
        } catch (Throwable ignored) {
            // malformed/unsupported config; metadata collection is best effort
        }
    }

    private static void flattenSection(String prefix, ConfigurationSection section, Map<String, String> out,
                                       int depth, int[] budget, int[] cap, String[] keyFilter) {
        if (depth > 6 || budget[0] >= cap[0]) {
            return;
        }
        for (String key : section.getKeys(false)) {
            if (budget[0] >= cap[0]) {
                return;
            }
            String path = prefix + key;
            if (keyFilter != null && !matchesFilter(path, keyFilter)) {
                if (section.isConfigurationSection(key)) {
                    // descend but do not emit the container key
                    flattenSection(path + ".", section.getConfigurationSection(key), out, depth + 1, budget, cap, keyFilter);
                }
                continue;
            }
            Object value = section.get(key);
            if (value instanceof ConfigurationSection) {
                flattenSection(path + ".", (ConfigurationSection) value, out, depth + 1, budget, cap, keyFilter);
            } else if (value != null) {
                if (isSensitive(key)) {
                    continue;
                }
                out.put(path, String.valueOf(value));
                budget[0]++;
            }
        }
    }

    private static boolean matchesFilter(String key, String[] filter) {
        String lower = key.toLowerCase(Locale.ROOT);
        for (String f : filter) {
            if (lower.contains(f)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isSensitive(String key) {
        String lower = key.toLowerCase(Locale.ROOT);
        return lower.contains("password") || lower.contains("secret") || lower.contains("token") ||
                lower.contains("credential") || lower.contains("api-key") || lower.contains("private-key");
    }

    @Override
    public Map<String, String> collectConfigHashes() {
        Path root = serverRoot();
        Map<String, String> hashes = new LinkedHashMap<>();
        for (String name : CONFIG_FILES) {
            Path file = root.resolve(name);
            if (!Files.isRegularFile(file)) {
                continue;
            }
            String hash = sha256(file);
            if (hash != null) {
                hashes.put(name, hash);
            }
        }
        return hashes;
    }

    @Override
    public String collectCombinedConfigHash() {
        return collectCombinedConfigHash(collectConfigHashes());
    }

    @Override
    public String collectCombinedConfigHash(Map<String, String> hashes) {
        if (hashes.isEmpty()) {
            return "";
        }
        StringBuilder builder = new StringBuilder();
        List<String> names = new ArrayList<>(hashes.keySet());
        Collections.sort(names);
        for (String name : names) {
            builder.append(name).append('=').append(hashes.get(name)).append('\n');
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] bytes = digest.digest(builder.toString().getBytes(StandardCharsets.UTF_8));
            return hex(bytes);
        } catch (NoSuchAlgorithmException e) {
            return "";
        }
    }

    private static String sha256(Path file) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] buffer = new byte[8192];
            try (java.io.InputStream in = Files.newInputStream(file)) {
                int n;
                while ((n = in.read(buffer)) > 0) {
                    digest.update(buffer, 0, n);
                }
            }
            return hex(digest.digest());
        } catch (IOException | NoSuchAlgorithmException e) {
            return null;
        }
    }

    private static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >>> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }

    private Path serverRoot() {
        Path cwd = Paths.get("").toAbsolutePath().normalize();
        if (Files.isRegularFile(cwd.resolve("server.properties"))) {
            return cwd;
        }
        try {
            File container = this.plugin.getServer().getWorldContainer();
            if (container != null) {
                Path p = container.toPath().toAbsolutePath().normalize();
                if (Files.isRegularFile(p.resolve("server.properties"))) {
                    return p;
                }
                if (p.getParent() != null && Files.isRegularFile(p.getParent().resolve("server.properties"))) {
                    return p.getParent();
                }
            }
        } catch (Throwable ignored) {
            // fall back to cwd
        }
        return cwd;
    }

    @Override
    public JvmEventRecorder createJvmEventRecorder() {
        return new JfrJvmEventRecorder();
    }

    private static void put(Map<String, String> map, String key, Object value) {
        if (value != null) {
            map.put(key, String.valueOf(value));
        }
    }
}
