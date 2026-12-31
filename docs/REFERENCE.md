# DeepProfiler reference (Paper 26.3)

DeepProfiler is a fork of [spark](https://github.com/lucko/spark) (base commit
`7296965`, version `1.10.191`, the exact version bundled in Paper 26.3-277) that adds a
deeper data layer for resource attribution and incident analysis. It is built as an
external Bukkit plugin `spark` and selected with the Paper flag
`-Dpaper.preferSparkPlugin=true`. The fork builds as version `1.10.197` (base
`v1.10-191` plus the deep-profiler release).

This document is the complete reference. [README](../README.md) has the quick start.

## Why the JVM flag is required

Paper bundles spark as `me.lucko.spark.paper.*` inside the server jar, so there is no
optional plugin jar to replace. Paper's `SparksFly` bootstrap skips the bundled command
only when `paper.preferSparkPlugin=true` is set; otherwise the built-in flavor owns
`/spark`. The fork is therefore deployed as `plugins/DeepProfiler-1.10.197.jar` and the
server must be started with:

```text
java -Dpaper.preferSparkPlugin=true -Xmx2G -XX:+UseG1GC -jar paper.jar --nogui
```

The fork loads only `spark-api`, `spark-common`, `spark-bukkit`, and `spark-deep-cli`
(`settings.gradle`); `spark-common` stays Java 8, while `spark-bukkit` targets Java 25
and Paper API `26.3.build.277-stable`.

## Build

```powershell
$env:JAVA_HOME = 'C:\Program Files\Java\jdk-25.0.5.1'
cd repos/spark
./gradlew :spark-bukkit:shadowJar :spark-deep-cli:shadowJar :spark-common:test :spark-deep-cli:test --no-daemon
```

Outputs:

- `spark-bukkit/build/libs/DeepProfiler-1.10.197.jar` — plugin jar
  (`plugins/DeepProfiler-1.10.197.jar`, keep no duplicate spark jar and empty `update/`)
- `spark-deep-cli/build/libs/DeepProfiler-CLI-1.10.197.jar` — analysis CLI

## Data format and compatibility

- `spark_deep.proto` defines `DeepProfileData` (format `spark-deep`, version 1) stored
  in `SamplerData.deep_profile = 9`. Classic tree, metadata, windows, and upload remain
  intact; an unmodified spark viewer ignores the unknown field.
- Deep data includes frames, sample buckets (resolution configurable, default 1 s),
  ticks + percentiles, slow ticks with sample stacks, spike captures (pre-roll ring,
  context events, world counts, high-rate post-spike burst), GC events with memory-pool
  before/after usage, world/entity/chunk/player samples and snapshots, markers,
  triggers, thread states, allocation rate/class histogram, lock classes, plugin/task
  attribution, safepoint/JIT events, native leaves, runtime/server settings/config
  hashes, overhead counters, and auto-capture state.
- The companion CLI reads both deep and classic profiles and ships HPROF analysis.

## User-facing additions

### Profiler flags (`/spark profiler start ...`)

Existing flags keep working (`--timeout` must be > 10 seconds, `--save-to-file`,
`--alloc`, `--lock`, `--only-ticks-over`, `--thread`, `--regex`, `--combine-all`,
`--not-combined`, `--interval`, `--force-java-sampler`, `--alloc-live-only`, ...).

New deep flags:

| Flag | Meaning |
|---|---|
| `--event wall\|cpu\|ctimer` | Async-profiler execution event (non-wall requires async-profiler) |
| `--thread-include <regex>` / `--thread-exclude <regex>` | Case-insensitive substring regex include/exclude filters (repeatable) |
| `--tag <text>` | Source tag stored in metadata |
| `--deep-resolution <ms>` | Sample bucket width (default 1000) |
| `--slow-tick-threshold <ms>` | Slow tick threshold (default 50) |
| `--slow-tick-samples` / `--no-slow-tick-samples` | Capture sample stacks per slow tick (default on) |
| `--spike-threshold <ms>` | Tick/spike trigger threshold (default 100) |
| `--spike-preroll <ticks>` | Tick ring buffer size kept for spike captures (default 100) |
| `--spike-burst-ms <ms>` / `--spike-burst-interval <ms>` | Post-spike high-rate burst (default 2000 ms / 5 ms; burst dumps the platform default dumper — the Server thread on Paper — even when the profile uses `--thread *`) |
| `--no-spike-burst` | Disable burst |
| `--no-deep` | Classic profile only |

Thread grouping (`by-pool`) now also groups JVM thread names such as
`C2 CompilerThread0`, `G1 Conc#1`, and `GC Thread#0`.

Spark's default thread dumper on Paper profiles only the **Server thread** (this is
standard spark behaviour and also applies to Java/async/lock/alloc modes). Pass
`--thread *` (optionally with `--thread-include`/`--thread-exclude`) when worker
threads, Netty, GC or plugin threads are needed; lock profiling of plugin worker
contention requires `--thread *` because its default filter is also the Server thread.

Invalid flags/timeouts are rejected before the background profiler is stopped. If a
foreground profiler fails to start (for example `--event cpu` on a kernel without CPU
timer support), the background profiler is restarted automatically and a clear error is
returned instead of leaving the server without a profiler. Errors mentioning
`Failed to create CPU timer` / `perf_event_open` include a hint to use `--event wall` or
enable perf events on the host.

Manual stop and timeout share one export per session. If a background sampler
was active, it resumes after export unless another recording has taken over
or the platform is closing. Explicit cancellation leaves profiling stopped.
Multiple files saved in the same second get a numeric suffix.

The JSON summary includes four additional overhead fields in 1.10.197.
Older recordings lack these measurements and will display protobuf defaults.

- `hook_wait_max_ms` measures the longest wait to enter the collector at
  tick start or end. The total callback cost includes this wait.
- `slow_queue_max_ms` measures the longest time between tick end and processing
  the interval. Native sampling normally processes intervals in batches at
  JFR window boundaries. This delay does not measure a server-thread stall.
- `slow_queue_overflows` counts intervals rejected by the 2,048-slot queue.
- `slow_ticks_dropped` includes both queue overflow and the retained-interval cap.

Background/auto sampler deep options (`plugins/spark/config.json`):

| Key | Default | Meaning |
|---|---:|---|
| `deepBackgroundEnabled` | `true` | Deep collector for background/auto profiles |
| `deepBackgroundSpikeBurst` | `true` | Post-spike burst for background/auto profiles |
| `deepBackgroundSlowTickSamples` | `true` | Slow-tick stacks for background/auto profiles |
| `deepBackgroundWorldTracking` | `true` | World/entity/chunk samples and snapshots |
| `deepBackgroundJfrEvents` | `true` | Rolling JFR safepoint/JIT events (60 s / 32 MiB) for background profiles |
| `deepResolutionMs` | `1000` | Deep bucket width |
| `deepProfileTag` | `""` | Background source tag |
| `backgroundProfilerThreadDumper` | `default` | `"all"` to include worker threads in background/auto profiles |
| `backgroundProfilerInterval` | `10` | Background sampling interval (ms) |
| `backgroundProfilerThreadGrouper` | `by-pool` | Background thread grouper |
| `backgroundProfilerEngine` | `async` | `java` forces the built-in engine |

### Deep commands

- `/spark deep status` — active collector counters (ticks, slow ticks, GC, spikes,
  overhead) and effective configuration.
- `/spark deep marker --message <text> [--category <name>]` — marker into the active
  timeline.
- `/spark autoprofiler status|enable|disable|list` — automatic background capture:
  - `enable [--mspt n] [--tps n] [--gc n] [--post n] [--keep n] [--interval n] [--tag text] [--pre n]`
  - triggers: MSPT, 1-minute TPS drop, GC pause, optional schedule; enabled/disabled and
    all thresholds are persisted in `plugins/spark/config.json` as `deepAutoCapture*`.
  - saves `plugins/spark/auto/auto-<timestamp>-<reason>.sparkprofile`, rotates to
    `--keep`, and restarts the background profiler with the pre-roll/tag applied.
  - a bounded rolling JFR recording (maxAge 60 s, maxSize 32 MiB) starts with the
    background sampler and stops at export, so auto-captured profiles include
    pre-trigger and post-trigger safepoint/JIT events within that window without keeping
    an unbounded recording. `deepBackgroundJfrEvents: false` disables it.

### Marker API

`spark-api` adds `me.lucko.spark.api.deep.SparkProfiler`:

```java
SparkProfiler.addMarker("my-plugin", "started heavy task");
SparkProfiler.addMarker("simple label"); // category "custom"
```

The class is dependency-free and safe to bundle in another plugin: if its copy has no
installed sink, it invokes the Bukkit plugin `spark` reflectively through
`BukkitSparkPlugin.addDeepMarker(category, label)`.

## `spark-deep-cli`

```text
java -jar DeepProfiler-CLI-1.10.197.jar summary  <profile> [--window s] [--top n] [--root substr] [--from ms] [--to ms] [--thread substr] [--json out] [--markdown out]
java -jar DeepProfiler-CLI-1.10.197.jar timeline <profile> [--from ms] [--to ms] [--json out]
java -jar DeepProfiler-CLI-1.10.197.jar diff     <a> <b> [--window s] [--top n] [--root substr] [--json out] [--markdown out]
java -jar DeepProfiler-CLI-1.10.197.jar heap summary <dump.hprof> [--top n] [--profile <profile>] [--json out] [--markdown out]
java -jar DeepProfiler-CLI-1.10.197.jar heap diff    <a.hprof> <b.hprof> [--top n] [--json out] [--markdown out]
```

- **summary**: self/inclusive frames, sources/owner rollup, scheduler tasks, thread
  state (active vs wall, cores), plugin/source stats, optional alloc/lock/native, GC,
  tick histogram, JVM safepoint/JIT summaries, world trackers, arbitrary window/range,
  `--root` stack root filter and `--thread` filter. Classic profiles fall back to tree
  aggregation. JSON schema `spark-deep-summary/1`.
- **timeline**: unified chronological events (slow ticks, spikes, GC, safepoints, JIT
  compiles, markers, triggers, world snapshots) with time/duration filters.
- **diff**: overall/window/class/source/plugin/task/state deltas, metadata changes
  (plugins, runtime, server settings) and profile hash comparison.
- **heap summary**: streaming HPROF 1.0.2 parser + Lengauer-Tarjan dominators + retained
  sizes. Reports sources/plugins/classloaders, top classes shallow/retained, top
  retained objects with dominator chain and top dominated children, biggest arrays, top
  static caches (class objects), and optional correlation with an allocation profile's
  `alloc_classes` (alloc bytes/count, heap instances, shallow/retained). JSON schema
  `spark-deep-heap/1`.
- **heap diff**: two dumps, class/source deltas by retained/shallow and top retained
  objects of B. JSON schema `spark-deep-heap-diff/1`.
- HPROF limits: the chunked reader (16 MiB window, long positions) supports files above
  2 GiB; memory is dominated by the object graph, so give the CLI enough heap (`-Xmx5G`
  used for the 808 MB / 10M-object smoke dump, ~12–22 s parse; scale up for larger).
  Compressed HPROF is not supported. A sparse >2 GiB chunk-boundary reader test is in
  `HprofSourceTest`.

## Verification performed (2026-12-24)

- `:spark-common:test` and `:spark-deep-cli:test` green (including collector, slow-tick
  Java backfill, allocation/lock modes, spike burst, marker API, analysis windows,
  filters, thread grouping, synthetic HPROF dominators, heap correlation/diff).
- Live on local Paper `26.3-277-1f0289c` with `-Dpaper.preferSparkPlugin=true`:
  - `spark profiler start --timeout 15 --save-to-file --tag final-live`, marker during
    capture, forced major GCs: profile captured 300 ticks, 2 GC events (328 ms total,
    181 ms max old), slow tick with 3 attributed samples, safepoints/JIT events (JFR),
    1 marker, spike capture with 2001-sample burst; CLI summary/timeline render all.
  - `/spark deep marker` + classic viewer fields present; no datapack/statistics errors.
  - `/spark autoprofiler enable --gc 50 --post 3 --keep 1 --tag auto-smoke --pre 5`:
    two GC triggers saved auto profiles, retention kept only the newest, profile has
    `launch_reason=auto`, `source=auto-smoke`, `auto_capture.trigger_reason=gc_pause`.
  - `--thread * --thread-include Server --thread-exclude Netty`: filtered dumper metadata
    and only matching threads in samples (regex is substring, case-insensitive).
- Heap summary and diff verified on the workspace's 808 MB `Spark profiles/heapdump.hprof`
  (~10M reachable objects, 482.55 MB shallow, summary ~12 s, diff ~29 s).
- **Linux / WSL1 verification** (Ubuntu 24.04 WSL1, kernel `4.4.0-26100-Microsoft`,
  Temurin JDK 25.0.5.1, Paper 26.3-277, async-profiler 4.5 loaded from the plugin):
  - `--event wall`: async profile saved (487 KB), engine async 4.5, JFR safepoint/JIT
    events and marker present, thread states SLEEPING/RUNNABLE with correct active/wall.
  - `--alloc`: allocation profiler ran and exported; 6.29 MB / 5 sampled classes in
    15 s (0.35–0.4 MB/s), class histogram, allocations by stack/source/plugin, ticks and
    JFR events; metadata `mode=allocation, event=alloc`; thread-state cores correctly
    omitted for non-execution modes.
  - `--lock`: idle run saved 0 contended locks; with a test plugin (3 worker threads
    contending on a monitor, markers every 10 ticks, `--thread *`) captured
    `java.lang.Object` 19.54 s / 13 events plus `DeepProfileCollector` 0.12 ms / 1 event;
    30 markers from the plugin's bundled `SparkProfiler` copy arrived via the reflective
    Bukkit bridge. (Without `--thread *`, lock profiling only sees the Server thread.)
  - Failed `--event cpu` on WSL1: async-profiler reports `Failed to create CPU timer`
    (WSL1 `perf_event_open` returns EINVAL); the command logs a clear error, restarts
    the background profiler (`Restarted the background profiler after a failed profiler
    start.`), and `spark profiler stop --save-to-file` then saves the restarted
    background profile (67 KB), proving recovery. `--event ctimer` fails the same way.
  - Invalid timeout (`<= 10 s`) no longer stops the background profiler because argument
    validation now runs before stopping it.
  - On Windows/Java local live run after 1.10.196 changes: auto-capture on forced major GC
    produced an auto profile with rolling JFR events from before the trigger (JIT events
    at offsets 54/68/2838 ms before a trigger at 4226 ms; JVM summary 1299 safepoints +
    97 compilations), plus 1 GC event and `mode=auto`; a `--thread *` profile with a
    203 ms slow tick captured a 401-sample burst at interval 5 ms with every burst sample
    on the Server thread (while thread states included all threads). Under 1.10.194 the
    trigger-window JFR had 993 events; 1.10.196 extends them into the 60 s pre-trigger
    window.

### VMware Ubuntu 24.04 real-Linux verification (kernel 6.8, OpenJDK 25.0.5.1)

- Paper 26.3-277 with `-Dpaper.preferSparkPlugin=true`, `plugins/DeepProfiler-1.10.195.jar`
  (tested before the 1.10.196 CPU-state fix), async-profiler 4.5 loaded; default
  `kernel.perf_event_paranoid=4`.
- `--event cpu --thread * --timeout 15` (1.10.196): succeeded; event `cpu`, 192 samples,
  768 ms value, state `CPU`, `active=768 ms`, `active_cores=0.051` (C2 496 ms,
  Server thread 136 ms, C1 84 ms); JFR 147 compilations. In 1.10.195 the same profile
  (Server thread only, 18 samples) labeled samples `DEFAULT`; 1.10.196 forces CPU state
  for cpu/ctimer events so active/active_cores work.
- `--event ctimer --thread * --timeout 15`: succeeded; 28 samples across
  `Server thread` (20 ms), `C2 CompilerThre` (68 ms), `C1 CompilerThre` (20 ms),
  `spark-monitoring` (4 ms); JFR 81 compilations.
- `--alloc --thread * --timeout 15`: succeeded; 11.0 MB / 21 samples / 5 classes,
  per-thread bytes (Server thread, async sampler worker, spark monitoring threads, Log4j).
- WSL1 remains unable to run `--event cpu|ctimer` (`perf_event_open` EINVAL /
  `Failed to create CPU timer`), while async wall/alloc/lock work there.

## Known limitations

- Local Windows server: async-profiler is unavailable, so only the built-in Java engine
  runs (wall-clock execution). On VMware Ubuntu (kernel 6.8) async `cpu`, `ctimer`,
  `alloc` and (on WSL1) `wall`/`lock` were verified live. WSL1 cannot run
  `--event cpu|ctimer` because it lacks `perf_event_open`/CPU timers; production
  containers with blocked perf/CPU timers should use `--event wall` as fallback.
- JFR safepoint/JIT capture: foreground profiles record from start; background profiles
  keep a rolling recording capped at 60 s / 32 MiB from background start and stop it at
  export, so pre-trigger events within that window are included and memory/disk stay
  bounded. Background deep collection, JFR, slow-tick samples, world tracking and spike
  burst are tunable/disableable through `deepBackground*` config keys.
- GC events rely on `GarbageCollectionNotificationInfo` (verified with G1, the JDK 25
  default); collectors that do not emit notifications yield no GC timeline entries.
- Entity types/player names exist only in periodic world snapshots (600 ticks by default),
  not in every 20-tick world sample.
- In allocation mode the profile still carries sample buckets/tree and source/plugin
  rollup in bytes (useful), but thread-state active/wall attribution is not meaningful
  and is reported as `applicable=false`.
- Java-engine slow-tick stacks use a bounded backfill buffer for runnable/blocked/server
  thread samples because Java dumps are processed before the tick-end event; async
  engine profiles attribute precisely after interval registration.
- Standard spark viewer/upload remains compatible but does not render deep fields; use
  the CLI (a viewer fork is future work).
- Heap shallow sizes follow HPROF record payload sizes (same convention as the prior
  Python analyzer); retained sizes are computed from the reachability graph. The chunked
  reader removes the 2 GiB mapping limit, but the in-memory graph still requires heap
  proportional to object/reference count; compressed HPROF is not supported.
