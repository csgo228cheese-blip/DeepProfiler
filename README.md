# DeepProfiler

[![build](https://github.com/csgo228cheese-blip/DeepProfiler/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/csgo228cheese-blip/DeepProfiler/actions/workflows/build.yml)
[![License: GPL v3](https://img.shields.io/badge/License-GPLv3-blue.svg)](LICENSE)
[![Paper 26.3](https://img.shields.io/badge/Paper-26.3-1f6feb.svg)](https://papermc.io/)

**DeepProfiler is a fork of [spark](https://github.com/lucko/spark) (base 1.10.191) for
Paper 26.3.** Spark answers "where does the time go"; DeepProfiler adds the deeper data
needed for to-the-point incident analysis: who is using CPU, memory, threads, GC, chunks
and entities right now, which plugin or scheduled task is responsible, what happened
around a lag spike, and what retains heap after a dump.

The plugin keeps spark's familiar `/spark` command, classic profile tree, uploads and
viewer compatibility. Deep data is stored in a backward-compatible protobuf field and is
read with the bundled `DeepProfiler CLI` (`summary`, `timeline`, `diff`, `heap`).

> Paper bundles spark inside the server jar. DeepProfiler is an external plugin named
> `spark` and is only activated when the server JVM is started with
> **`-Dpaper.preferSparkPlugin=true`**.

## Highlights

| Area | What DeepProfiler adds |
|---|---|
| Unified timeline | GC events with memory-pool usage before/after, ticks, world/entity/chunk/player samples, markers, auto-capture triggers, JFR safepoint and JIT compilation events |
| Ticks | Per-window histogram (p50/p95/p99/p99.9/max), slow-tick list with attributed sample stacks, thresholds for >50/100/200/500 ms |
| Spike capture | Pre-roll tick ring buffer, context events, world counts and a high-rate post-spike burst (default 2000 ms / 5 ms; in a `--thread *` profile the burst follows the platform default dumper, i.e. the Server thread on Paper) |
| Execution attribution | Self/inclusive frames per window, thread states (active vs wall, cores), source/plugin rollup, scheduler task attribution, native leaves |
| Threads | Include/exclude regex filters, JVM thread grouping, `wall`/`cpu`/`ctimer` event selection, allocation/lock modes |
| Allocation & locks | Allocation rate timeline and class histogram, allocations by stack/source/plugin, contended lock classes and durations |
| JVM events | Safepoint and JIT compilation timeline/summary via JFR (`jdk.SafepointBegin`, `jdk.Compilation`) |
| Metadata | Runtime/JVM flags (redacted), cgroup, server settings, config SHA-256 hashes, initial/final world snapshots, overhead counters |
| Auto-capture | Trigger background captures on MSPT, 1-minute TPS, GC pause or schedule; rotation, tags, pre-roll; bounded rolling JFR (maxAge 60 s / maxSize 32 MiB) runs with the background sampler so saved incident profiles include safepoint/JIT events from before the trigger |
| Marker API | `SparkProfiler.addMarker(label)` / `addMarker(category, label)`, works from other plugins without a hard dependency |
| CLI | `summary` (JSON/Markdown, arbitrary windows, filters), `timeline`, `diff`, and HPROF heap analysis with Lengauer-Tarjan dominators, retained sizes, static caches, top arrays, classloader/plugin breakdown and allocation-profile correlation |
| Heap diff | Compare two HPROF dumps by retained/shallow growth per class/source, plus top retained objects |

Full flag/command/CLI reference: **[docs/REFERENCE.md](docs/REFERENCE.md)**.

## Requirements

- Paper **26.3** (built against `paper-api 26.3.build.277-stable`)
- Java **25** for the server; the CLI needs Java 17+
- Linux (`amd64`/`aarch64`) for async-profiler features: async `wall`, `cpu`, `ctimer`,
  allocation and lock profiling. On Windows/macOS unsupported platforms spark's built-in
  Java engine runs (wall-clock execution only)
- No other plugins required; optional PlaceholderAPI is supported like in spark

## Install

1. Download `DeepProfiler-1.10.196.jar` (plugin) and `DeepProfiler-CLI-1.10.196.jar` (CLI)
   from [Releases](https://github.com/csgo228cheese-blip/DeepProfiler/releases/latest).
2. Put the plugin in `plugins/DeepProfiler-1.10.196.jar`. Remove any other jar that
   declares plugin name `spark` and make sure `plugins/update/` is empty.
3. Start the server with the Paper flag:

   ```bash
   java -Dpaper.preferSparkPlugin=true -Xmx2G -XX:+UseG1GC -jar paper.jar --nogui
   ```

4. Verify `logs/latest.log` contains:

   ```text
   [spark] Loading server plugin spark v1.10.196
   [spark] Enabling spark v1.10.196
   [spark] Using Paper ServerTickStartEvent for tick monitoring
   [spark] Starting background profiler...
   ```

   The line `This server bundles the spark profiler` comes from Paper's built-in copy and
   is always printed; it does not mean the bundled profiler is active.

## Quick start

Start a 30-second profile and inspect it:

```text
/spark profiler start --timeout 30 --save-to-file --tag incident-42 --thread *
```

The profile is written to `plugins/spark/profile-<time>.sparkprofile`. Analyse it:

```bash
java -jar DeepProfiler-CLI-1.10.196.jar summary plugins/spark/profile-2026-12-24_01.51.38.sparkprofile \
  --window 15 --top 15 --json report.json --markdown report.md
java -jar DeepProfiler-CLI-1.10.196.jar timeline plugins/spark/profile-2026-12-24_01.51.38.sparkprofile \
  --json timeline.json
java -jar DeepProfiler-CLI-1.10.196.jar diff old.sparkprofile new.sparkprofile \
  --window 60 --top 20 --json diff.json --markdown diff.md
```

- `--thread *` profiles all threads. Spark's default thread dumper on Paper is **only the
  Server thread** (this also applies to allocation and lock modes). Add
  `--thread-include <regex>` / `--thread-exclude <regex>` to focus, e.g.
  `--thread * --thread-include "^Netty" --thread-exclude "Worker"`.
- Async event choice: `--event wall` (default), `--event cpu`, `--event ctimer`
  (the last two require async-profiler on Linux).
- Allocation and lock profiles: `--alloc`, `--alloc-live-only`, `--lock`; add
  `--thread *` to include worker threads when profiling lock contention.

### Deep commands

| Command | Purpose |
|---|---|
| `/spark deep status` | Active deep collector counters and effective configuration |
| `/spark deep marker --message <text> [--category <name>]` | Add a marker to the active profile timeline |
| `/spark autoprofiler status` | Show triggers, capture state and last trigger |
| `/spark autoprofiler enable [--mspt n] [--tps n] [--gc n] [--post n] [--keep n] [--interval n] [--tag text] [--pre n]` | Enable automatic background captures |
| `/spark autoprofiler disable` | Disable automatic captures |
| `/spark autoprofiler list` | List saved captures in `plugins/spark/auto/` |

Auto-captured profiles are saved as `plugins/spark/auto/auto-<timestamp>-<reason>.sparkprofile`
and rotated to `--keep` newest files. Settings persist in `plugins/spark/config.json`
under `deepAutoCapture*`. Enabling auto-capture restarts the background sampler so the
tag and pre-roll apply immediately. The background sampler runs a bounded rolling JFR
recording (`maxAge` 60 s, `maxSize` 32 MiB) from collector start and stops it when the
auto profile is exported, so incident profiles include safepoint/JIT events from before
the trigger (even if the spike itself was caused by a safepoint or JIT compilation).

Background deep collection is configurable in `plugins/spark/config.json`:

| Key | Default | Effect |
|---|---:|---|
| `deepBackgroundEnabled` | `true` | Deep collector for the background/auto sampler (set `false` for classic-only background profiles) |
| `deepBackgroundSpikeBurst` | `true` | Post-spike high-rate burst for background/auto profiles |
| `deepBackgroundSlowTickSamples` | `true` | Slow-tick stack samples in background profiles |
| `deepBackgroundWorldTracking` | `true` | World/entity/chunk samples (`20` ticks) and snapshots (`600` ticks) |
| `deepBackgroundJfrEvents` | `true` | Rolling JFR safepoint/JIT events (60 s / 32 MiB) for background/auto profiles |
| `deepResolutionMs` | `1000` | Deep sample bucket width |
| `deepProfileTag` | `""` | Source tag for background profiles when auto-capture is off |
| `backgroundProfilerThreadDumper` | `default` | Set to `"all"` so auto profiles include worker/Netty threads instead of only the Server thread |

The background sampler uses spark's `backgroundProfilerInterval`,
`backgroundProfilerThreadGrouper` and `backgroundProfilerEngine` keys too.

### Profiler flags added on top of spark

`--event wall|cpu|ctimer`, `--thread-include`, `--thread-exclude`, `--tag`,
`--deep-resolution <ms>`, `--slow-tick-threshold <ms>`, `--spike-threshold <ms>`,
`--spike-preroll <ticks>`, `--spike-burst-ms <ms>`, `--spike-burst-interval <ms>`,
`--no-spike-burst`, `--no-slow-tick-samples`, `--no-deep`. The default burst interval is
5 ms; the burst dumps the platform's default threads (Server thread on Paper) even when
the profile itself uses `--thread *`, to avoid dumping every thread at the exact moment
the server is lagging.

All classic spark flags still work (`--timeout` must be > 10 seconds, `--save-to-file`,
`--alloc`, `--lock`, `--only-ticks-over`, `--thread`, `--regex`, `--combine-all`,
`--not-combined`, `--interval`, `--force-java-sampler`, ...). Invalid arguments are
rejected before the background profiler is stopped; if starting a foreground profiler
fails, the background profiler is restarted automatically and the error is logged. If
async-profiler rejects `cpu`/`ctimer` because the environment blocks `perf_event_open`
or CPU timers (containers/WSL), the error message suggests `--event wall`.

### Marker API

`me.lucko.spark.api.deep.SparkProfiler` is a tiny dependency-free class (MIT, part of
`spark-api`). Bundle its source in your plugin or call it from code compiled against the
plugin; if your plugin's classloader has no installed sink it invokes the Bukkit plugin
`spark` reflectively, so it also works when `spark-api` is shaded.

```java
import me.lucko.spark.api.deep.SparkProfiler;

SparkProfiler.addMarker("my-plugin", "started heavy task");
SparkProfiler.addMarker("simple label"); // category "custom"
```

Markers appear in the timeline, summary and in the active profile whether it is a manual
or background/auto-captured profile.

### Heap analysis

```bash
java -Xmx5G -jar DeepProfiler-CLI-1.10.196.jar heap summary heapdump.hprof --top 20 \
  --profile alloc.sparkprofile --json heap.json --markdown heap.md
java -Xmx5G -jar DeepProfiler-CLI-1.10.196.jar heap diff old.hprof new.hprof \
  --top 20 --json heap-diff.json --markdown heap-diff.md
```

`heap summary` streams an HPROF 1.0.2 dump, computes Lengauer-Tarjan dominators and
retained sizes, and reports:

- objects by source/plugin, classloader and class (shallow and dominant-chain retained)
- top retained objects with dominator chain and largest dominated children
- biggest arrays and top static caches (class objects)
- optional correlation with an allocation profile: allocation bytes/count vs heap
  instances/shallow/retained for the same classes

Use `-Xmx5G` or more for large dumps (an 808 MB / ~10M-object dump parses in ~12–22 s,
a two-dump diff in ~29 s). The HPROF reader is chunked (16 MiB window, long file
positions) and accepts files larger than 2 GiB; memory use is dominated by the object
graph, so raise `-Xmx` proportionally for 2–4 GiB dumps. Compressed HPROF is not
supported (pass an uncompressed dump).

## How it works

- Base: spark `1.10.191` (`7296965`). The fork preserves the classic profile data and
  upload/viewer path; deep data is `spark.DeepProfileData` stored in
  `SamplerData.deep_profile = 9` (`spark_deep.proto`). Standard spark viewers ignore the
  unknown field; DeepProfiler CLI reads both deep and classic profiles.
- Deep sampling runs alongside the sampler: async-profiler JFR segments carry timestamps
  and thread states; `clock=monotonic` is always used so samples correlate with ticks,
  GC, world events and JFR safepoint/JIT events. The Java fallback samples time buckets,
  thread states, slow ticks and spikes with a bounded back-to-back buffer for slow-tick
  samples.
- Everything runs inside `/spark`; there is no separate daemon or external service.

## Compatibility and known limitations

- **Windows / unsupported platforms:** only the built-in Java engine (wall-clock
  execution). `--alloc`, `--lock`, `--event cpu|ctimer` require async-profiler on Linux.
- **Verified on Linux:** on a VMware Workstation Ubuntu 24.04 VM (kernel 6.8, OpenJDK 25,
  Paper 26.3-277, default `perf_event_paranoid=4`) async-profiler 4.5 ran `--event cpu`,
  `--event ctimer --thread *` and `--alloc --thread *` successfully. On WSL1, which lacks
  `perf_event_open`/CPU timers, `--event cpu|ctimer` fail with a clear hint and the
  background profiler is restored. Production containers that block CPU timers/perf
  events should use `--event wall` as the fallback.
- **Background/auto profiles:** foreground profiles record JFR from start; background
  profiles keep a rolling JFR capped at 60 s / 32 MiB from background start and stop it
  at export, so pre-trigger safepoint/JIT events are included within that window and the
  recording stays bounded. Background deep collection, JFR and burst can be
  tuned/disabled with the `deepBackground*` keys above.
- **GC events:** collected from `GarbageCollectionNotificationInfo` (verified with G1,
  the JDK 25 default used on the server); collectors that do not emit GC notifications
  will produce no GC timeline entries.
- **World details:** entity types and player names are captured only in the periodic
  world snapshots (every 600 ticks by default), not in every 20-tick world sample.
- **Non-execution profiles:** allocation and lock profiles still carry sample stacks and
  source/plugin rollup (in bytes / ms), but thread-state active/wall metrics are marked
  `applicable=false`.
- **Lock profiling scope:** default thread dumper on Paper is the Server thread. Use
  `--thread *` to include plugin/worker threads in lock contention results.
- **Viewer:** classic spark viewer/upload remains compatible, but deep fields are not
  visualized there; use the CLI JSON/Markdown reports (a viewer fork is future work).
- **Heap limits:** the chunked reader supports files above 2 GiB but the in-memory
  object graph still scales with object/reference count; compressed HPROF is not
  supported. Shallow sizes follow HPROF record payload sizes, retained sizes come from
  the reachability graph.

## Build from source

```bash
./gradlew :spark-bukkit:shadowJar :spark-deep-cli:shadowJar :spark-common:test :spark-deep-cli:test --no-daemon
```

Outputs:

- `spark-bukkit/build/libs/DeepProfiler-1.10.196.jar` (plugin; put in `plugins/`)
- `spark-deep-cli/build/libs/DeepProfiler-CLI-1.10.196.jar` (CLI)

`spark-common` compiles for Java 8, `spark-bukkit` for Java 25 (Paper 26.3), and
`spark-deep-cli` for Java 17. Tested with JDK 25.0.5.1.

### Repository layout

| Path | Contents |
|---|---|
| `spark-api` | Public API incl. `SparkProfiler` marker API |
| `spark-common` | Sampler core, deep collector/accumulator/analysis, commands, auto-capture |
| `spark-bukkit` | Paper/Bukkit plugin bridge, world/GC/JFR hooks, config |
| `spark-deep-cli` | Summary/timeline/diff CLI and HPROF dominator/heap analyzer |
| `docs/REFERENCE.md` | Full command, flag, data-format, CLI and verification reference |

## Verification summary

- Unit tests in `:spark-common:test` and `:spark-deep-cli:test` cover the collector,
  slow-tick backfill, allocation/lock/proto export, spike burst, marker API, analysis
  windows/filters/attribution, thread grouping, synthetic HPROF dominators, heap
  allocation correlation, heap diff and a sparse >2 GiB chunk-boundary reader test.
- Live Paper 26.3-277 (Windows, built-in Java engine): foreground profile with marker and
  forced major GCs (GC events, slow tick with attributed samples, JFR safepoint/JIT,
  spike burst); auto-capture on GC with retention, tag and JFR events including
  pre-trigger JIT events (offsets 54/68/2838 ms before a trigger at 4226 ms) from the
  rolling buffer; `--thread *` profile where the burst stays Server-thread-only at 5 ms;
  thread filters; 808 MB HPROF summary/diff (identical reachable/shallow counts with the
  chunked reader).
- Live Paper 26.3-277 (Linux/WSL1, async-profiler 4.5): async `wall`, `alloc` (6.29 MB /
  5 classes in 15 s) and `lock --thread *` (contended `java.lang.Object` 19.54 s / 13
  events) with markers delivered from an external plugin through the reflective bridge.
- Live Paper 26.3-277 on VMware Ubuntu 24.04 (kernel 6.8, real Linux): `--event cpu
  --thread *` (192 samples / 768 ms active, state `CPU`, active_cores 0.051; JFR 147
  compilations), `--event ctimer --thread *` (28 samples across Server/C1/C2/spark
  threads) and `--alloc --thread *` (11.0 MB / 21 samples / 5 classes) all succeeded
  with async-profiler 4.5.

## License

Spark (and therefore the core of DeepProfiler, derived from spark `1.10.191`) is licensed
under the **GNU General Public License v3.0 or later** (`GPL-3.0-or-later`); the full text
is in [LICENSE](LICENSE). The upstream `spark-api` module is licensed under the **MIT
License** and keeps its MIT headers ([LICENSE-API](LICENSE-API)).

DeepProfiler's fork additions are distributed under the same GPL-3.0-or-later terms as
the Spark core. The GPLv3 core cannot be relicensed to MIT as a whole; AGPLv3 would be
compatible for a combined work under GPLv3 §13, but GPLv3 matching Spark was chosen to
keep the fork simple and upstream-compatible.

DeepProfiler is not affiliated with or endorsed by PaperMC or spark's maintainers.
Spark is Copyright (c) lucko (Luck) and contributors.
