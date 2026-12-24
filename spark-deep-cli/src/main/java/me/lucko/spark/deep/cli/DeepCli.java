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

import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Command line entry point for spark-deep profile and heap analysis.
 */
public final class DeepCli {

    private DeepCli() {
    }

    public static void main(String[] args) {
        if (args.length == 0) {
            printHelp();
            System.exit(1);
            return;
        }
        String command = args[0].toLowerCase(java.util.Locale.ROOT);
        try {
            switch (command) {
                case "summary":
                case "report":
                    runProfileSummary(args);
                    break;
                case "timeline":
                    runTimeline(args);
                    break;
                case "diff":
                case "compare":
                    runDiff(args);
                    break;
                case "help":
                case "--help":
                case "-h":
                    printHelp();
                    break;
                default:
                    if (command.equals("heap") || command.equals("hprof")) {
                        HeapCli.run(args);
                    } else {
                        System.err.println("Unknown command: " + args[0]);
                        printHelp();
                        System.exit(1);
                    }
            }
        } catch (CliException e) {
            System.err.println("error: " + e.getMessage());
            System.exit(1);
        } catch (Exception e) {
            System.err.println("error: " + e);
            e.printStackTrace(System.err);
            System.exit(1);
        }
    }

    private static void runProfileSummary(String[] args) throws Exception {
        if (args.length < 2 || args[1].startsWith("--")) {
            throw new CliException("usage: summary <profile.sparkprofile> [--window 60] [--top 25] [--root substr] [--from 0] [--to <ms>] [--json out.json] [--markdown out.md]");
        }
        Path profile = Paths.get(args[1]);
        CliOptions options = CliOptions.parse(args, 2);
        ProfileReport report = ProfileReport.load(profile, options);
        String markdown = report.buildSummaryMarkdown();
        String json = report.buildSummaryJson();
        if (options.has("markdown")) {
            Path out = Paths.get(options.require("markdown"));
            java.nio.file.Files.write(out, markdown.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            System.out.println("wrote " + out);
        } else {
            System.out.println(markdown);
        }
        if (options.has("json")) {
            Path out = Paths.get(options.require("json"));
            java.nio.file.Files.write(out, json.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            System.out.println("wrote " + out);
        }
    }

    private static void runTimeline(String[] args) throws Exception {
        if (args.length < 2 || args[1].startsWith("--")) {
            throw new CliException("usage: timeline <profile.sparkprofile> [--from 0] [--to <ms>] [--json out.json]");
        }
        Path profile = Paths.get(args[1]);
        CliOptions options = CliOptions.parse(args, 2);
        ProfileReport report = ProfileReport.load(profile, options);
        if (options.has("json")) {
            Path out = Paths.get(options.require("json"));
            java.nio.file.Files.write(out, report.buildTimelineJson().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            System.out.println("wrote " + out);
        } else {
            System.out.println(report.buildTimelineText());
        }
    }

    private static void runDiff(String[] args) throws Exception {
        if (args.length < 3 || args[1].startsWith("--") || args[2].startsWith("--")) {
            throw new CliException("usage: diff <a.sparkprofile> <b.sparkprofile> [--window 60] [--top 25] [--root substr] [--json out.json] [--markdown out.md]");
        }
        Path a = Paths.get(args[1]);
        Path b = Paths.get(args[2]);
        CliOptions options = CliOptions.parse(args, 3);
        ProfileReport reportA = ProfileReport.load(a, options);
        ProfileReport reportB = ProfileReport.load(b, options);
        ProfileDiff diff = new ProfileDiff(reportA, reportB, options);
        if (options.has("markdown")) {
            Path out = Paths.get(options.require("markdown"));
            java.nio.file.Files.write(out, diff.buildMarkdown().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            System.out.println("wrote " + out);
        } else {
            System.out.println(diff.buildMarkdown());
        }
        if (options.has("json")) {
            Path out = Paths.get(options.require("json"));
            java.nio.file.Files.write(out, diff.buildJson().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            System.out.println("wrote " + out);
        }
    }

    private static void printHelp() {
        System.out.println("DeepProfiler CLI - analysis tools for DeepProfiler (spark fork) profiles");
        System.out.println();
        System.out.println("Usage:");
        System.out.println("  summary <profile.sparkprofile> [--window <seconds>] [--top <n>] [--root <substring>]");
        System.out.println("          [--from <ms>] [--to <ms>] [--thread <substring>] [--json <out>] [--markdown <out>]");
        System.out.println("  timeline <profile.sparkprofile> [--from <ms>] [--to <ms>] [--json <out>]");
        System.out.println("  diff <a.sparkprofile> <b.sparkprofile> [--window <seconds>] [--top <n>] [--root <substring>]");
        System.out.println("       [--json <out>] [--markdown <out>]");
        System.out.println("  heap summary <dump.hprof> [--top <n>] [--profile <sparkprofile>] [--json <out>] [--markdown <out>]");
        System.out.println("  heap diff <a.hprof> <b.hprof> [--top <n>] [--json <out>] [--markdown <out>]");
    }
}
