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

import me.lucko.spark.common.SparkPlatform;
import me.lucko.spark.common.command.Arguments;
import me.lucko.spark.common.command.Command;
import me.lucko.spark.common.command.CommandModule;
import me.lucko.spark.common.command.CommandResponseHandler;
import me.lucko.spark.common.command.sender.CommandSender;
import me.lucko.spark.common.command.tabcomplete.CompletionSupplier;
import me.lucko.spark.common.command.tabcomplete.TabCompleter;
import me.lucko.spark.common.sampler.AbstractSampler;
import me.lucko.spark.common.sampler.Sampler;
import me.lucko.spark.common.sampler.SamplerMode;
import me.lucko.spark.common.util.FormatUtil;
import net.kyori.adventure.text.Component;

import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import static net.kyori.adventure.text.Component.text;
import static net.kyori.adventure.text.format.NamedTextColor.GOLD;
import static net.kyori.adventure.text.format.NamedTextColor.GRAY;
import static net.kyori.adventure.text.format.NamedTextColor.RED;

/**
 * Deep-profiler commands: {@code /spark deep ...} and {@code /spark autoprofiler ...}.
 */
public final class DeepModule implements CommandModule {

    @Override
    public void registerCommands(Consumer<Command> consumer) {
        consumer.accept(Command.builder()
                .aliases("deep")
                .allowSubCommand(true)
                .argumentUsage("status", "", "show deep collector and auto-capture state")
                .argumentUsage("marker", "message", "add a marker to the active profile timeline")
                .argumentUsage("marker", "category", "marker category (default: custom)")
                .executor(this::deep)
                .tabCompleter((platform, sender, arguments) -> TabCompleter.create()
                        .at(0, CompletionSupplier.startsWith(Arrays.asList("status", "marker")))
                        .from(1, CompletionSupplier.startsWith(Arrays.asList("--message", "--category")))
                        .complete(arguments))
                .build());

        consumer.accept(Command.builder()
                .aliases("autoprofiler", "autocapture")
                .allowSubCommand(true)
                .argumentUsage("status", "", "show auto-capture configuration")
                .argumentUsage("enable", "", "enable automatic spike/GC/TPS/schedule captures")
                .argumentUsage("enable", "mspt", "MSPT trigger in milliseconds")
                .argumentUsage("enable", "tps", "1-minute TPS drop trigger")
                .argumentUsage("enable", "gc", "GC pause trigger in milliseconds")
                .argumentUsage("enable", "post", "post-trigger capture seconds")
                .argumentUsage("enable", "keep", "number of auto profiles to keep")
                .argumentUsage("enable", "interval", "scheduled capture interval in minutes (0=off)")
                .argumentUsage("enable", "tag", "source tag for auto profiles")
                .argumentUsage("enable", "pre", "pre-roll ring buffer seconds")
                .argumentUsage("disable", "", "disable automatic captures")
                .argumentUsage("list", "", "list auto-captured profiles")
                .executor(this::autoProfiler)
                .tabCompleter((platform, sender, arguments) -> TabCompleter.create()
                        .at(0, CompletionSupplier.startsWith(Arrays.asList("status", "enable", "disable", "list")))
                        .from(1, CompletionSupplier.startsWith(Arrays.asList(
                                "--mspt", "--tps", "--gc", "--post", "--keep", "--interval", "--tag", "--pre")))
                        .complete(arguments))
                .build());
    }

    private void deep(SparkPlatform platform, CommandSender sender, CommandResponseHandler resp, Arguments arguments) {
        String sub = arguments.subCommand();
        if (sub == null || sub.equals("status")) {
            deepStatus(platform, resp);
            return;
        }
        if (sub.equals("marker")) {
            deepMarker(platform, resp, arguments);
            return;
        }
        resp.replyPrefixed(text("Usage: /spark deep <status|marker> [--message <text>] [--category <name>]", RED));
    }

    private void deepStatus(SparkPlatform platform, CommandResponseHandler resp) {
        Sampler sampler = platform.getSamplerContainer().getActiveSampler();
        if (sampler == null) {
            resp.replyPrefixed(text("The profiler isn't running."));
        } else if (sampler instanceof AbstractSampler) {
            AbstractSampler as = (AbstractSampler) sampler;
            DeepProfileCollector collector = as.getDeepCollector();
            if (collector == null) {
                resp.replyPrefixed(text("Profiler is running, deep collection is disabled.", GOLD));
            } else {
                DeepProfileConfig c = collector.getConfig();
                resp.replyPrefixed(text("Deep profiler: " + sampler.getMode().name().toLowerCase() +
                        " (" + (sampler.isRunningInBackground() ? "background" : "manual") + ")", GOLD));
                resp.replyPrefixed(text("Resolution: " + c.deepResolutionMs() + "ms, slow tick: " + c.slowTickThresholdMs() +
                        "ms, spike: " + c.spikeThresholdMs() + "ms, pre-roll: " + c.spikePreRollTicks() + " ticks", GRAY));
                resp.replyPrefixed(text("Captured: ticks=" + collector.getTickCount() + ", slow=" + collector.getSlowTickCount() +
                        ", gc=" + collector.getGcEventCount() + ", spikes=" + collector.getSpikeCount() +
                        ", markers=" + collector.getMarkerCount(), GRAY));
            }
        } else {
            resp.replyPrefixed(text("Profiler is running.", GOLD));
        }
        DeepAutoCaptureManager auto = platform.getDeepAutoCaptureManager();
        if (auto != null) {
            for (String line : auto.statusLines()) {
                resp.replyPrefixed(text(line, GRAY));
            }
        }
    }

    private void deepMarker(SparkPlatform platform, CommandResponseHandler resp, Arguments arguments) {
        Set<String> messages = arguments.stringFlag("message");
        if (messages.isEmpty()) {
            resp.replyPrefixed(text("Please provide marker text with '--message <text>'.", RED));
            return;
        }
        String message = String.join(" ", messages).trim();
        if (message.isEmpty()) {
            resp.replyPrefixed(text("Please provide marker text with '--message <text>'.", RED));
            return;
        }
        String category = "custom";
        for (String value : arguments.stringFlag("category")) {
            if (value != null && !value.trim().isEmpty()) {
                category = value.trim();
                break;
            }
        }
        Sampler sampler = platform.getSamplerContainer().getActiveSampler();
        if (!(sampler instanceof AbstractSampler) || ((AbstractSampler) sampler).getDeepCollector() == null) {
            resp.replyPrefixed(text("No deep profiler is currently recording.", RED));
            return;
        }
        ((AbstractSampler) sampler).getDeepCollector().recordMarker(category, message);
        resp.replyPrefixed(text("Marker added: [" + category + "] " + message, GOLD));
    }

    private void autoProfiler(SparkPlatform platform, CommandSender sender, CommandResponseHandler resp, Arguments arguments) {
        DeepAutoCaptureManager auto = platform.getDeepAutoCaptureManager();
        if (auto == null) {
            resp.replyPrefixed(text("Auto-capture is not available on this platform.", RED));
            return;
        }
        String sub = arguments.subCommand();
        if (sub == null || sub.equals("status")) {
            for (String line : auto.statusLines()) {
                resp.replyPrefixed(text(line, GRAY));
            }
            return;
        }
        if (sub.equals("enable")) {
            int mspt = arguments.intFlag("mspt");
            if (mspt > 0) auto.setMsptThresholdMs(mspt);
            double tps = arguments.doubleFlag("tps");
            if (tps > 0) auto.setMinTps(tps);
            int gc = arguments.intFlag("gc");
            if (gc > 0) auto.setGcThresholdMs(gc);
            boolean postSet = arguments.boolFlag("post");
            int post = arguments.intFlag("post");
            if (postSet) auto.setPostSeconds(Math.max(0, post));
            int keep = arguments.intFlag("keep");
            if (keep > 0) auto.setKeep(keep);
            boolean intervalSet = arguments.boolFlag("interval");
            int interval = arguments.intFlag("interval");
            if (intervalSet) auto.setIntervalMinutes(Math.max(0, interval));
            String tag = first(arguments.stringFlag("tag"));
            if (tag != null) auto.setTag(tag);
            int pre = arguments.intFlag("pre");
            if (pre > 0) auto.setPreSeconds(pre);
            auto.setEnabled(true);
            resp.replyPrefixed(text("Auto-capture enabled.", GOLD));
            for (String line : auto.statusLines()) {
                resp.replyPrefixed(text(line, GRAY));
            }
            return;
        }
        if (sub.equals("disable")) {
            auto.setEnabled(false);
            resp.replyPrefixed(text("Auto-capture disabled.", GOLD));
            return;
        }
        if (sub.equals("list")) {
            List<DeepAutoCaptureManager.AutoProfileInfo> profiles = auto.listProfiles();
            if (profiles.isEmpty()) {
                resp.replyPrefixed(text("No auto-captured profiles yet.", GRAY));
                return;
            }
            SimpleDateFormat format = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            for (DeepAutoCaptureManager.AutoProfileInfo info : profiles) {
                resp.replyPrefixed(text(info.name + "  " + FormatUtil.formatBytes(info.sizeBytes) +
                        "  " + format.format(new Date(info.modifiedMs)), GRAY));
            }
            return;
        }
        resp.replyPrefixed(text("Usage: /spark autoprofiler <status|enable|disable|list> [--mspt n --tps n --gc n --post n --keep n --interval n --tag text --pre n]", RED));
    }

    private static String first(Set<String> values) {
        if (values == null) {
            return null;
        }
        for (String value : values) {
            if (value != null && !value.trim().isEmpty()) {
                return value.trim();
            }
        }
        return null;
    }
}
