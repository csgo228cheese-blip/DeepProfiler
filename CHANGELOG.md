# Changelog

## 1.10.201 — 2027-01-01

- Cancel the thread dump task when each spike burst ends. Previously it kept
  requesting JVM thread dumps until the profile stopped.
- Space burst samples by a fixed delay and skip expired work after long pauses.

## 1.10.200 — 2027-01-01

- Build world sample protobufs during export. Keep the original tick timestamps,
  per-world counts and interval deltas, including events for unloaded worlds.

## 1.10.199 — 2027-01-01

- Use Paper's player count for count-only world samples. Full snapshots still
  record names, types and exact block entity counts on the server thread.
- Reuse immutable entity type labels across snapshots and event callbacks.
- Copy name lists when publishing detailed snapshots to preserve their contents.

## 1.10.198 — 2026-12-31

- Share one detailed world snapshot when the count and detail intervals coincide.
  Derive the online count from the same player list used to capture names.
- Export callback pair counts, the number taking at least 1 ms and a P99 upper
  bound including collector lock wait. The fixed histogram rounds up to a
  microsecond and uses the observed maximum for ranks above 10 ms.
- Report count, total and maximum time for world snapshots, including startup.
  Older captures remain readable. CLI JSON omits unavailable timing fields.

## 1.10.197 — 2026-12-31

- Disarm the native sampler timeout on manual stop. Coordinate manual stop,
  timeout, cancellation and auto-capture by sampler identity. Restart a displaced
  background session after export, including export failure, unless a later
  session or server shutdown supersedes it.
- Prepare config hashes, cached YAML settings and JFR before installing tick
  callbacks. Detach callbacks before reading the recording. Keep live Bukkit
  world and server queries on the server thread.
- Move slow-tick attribution to sample consumers through a bounded queue.
  Measure tick callback monitor wait, queue delay and dropped intervals.
  Drain Java workers before final export. Save colliding file names separately.
- Compute rolling statistics on consistent private snapshots without holding
  a reader lock during sorting. Use a single build version for both jars.

## 1.10.196 — 2026-12-24

### Fixed

- CPU/ctimer profile samples are now attributed as `CPU` thread state instead of
  `DEFAULT` (both `jdk.CPUTimeSample` and async-profiler's `jdk.ExecutionSample` with
  `DEFAULT` state for `--event cpu`/`ctimer`), so `active`/`active_cores` are populated
  in `summary` for those events.

### Verified on real Linux (VMware Workstation, Ubuntu 24.04, kernel 6.8, JDK 25)

- `--event cpu` (async-profiler 4.5) ran successfully on the Ubuntu VM with default
  `kernel.perf_event_paranoid=4`: 15 s profile; final 1.10.196 run `--event cpu --thread *`
  produced 192 samples / 768 ms active (state `CPU`, `active_cores=0.051`; C2 496 ms,
  Server thread 136 ms, C1 84 ms); `--event ctimer --thread *` also succeeded (28 samples
  across Server, C1/C2 compiler and spark threads); `--alloc --thread *` produced
  11.0 MB / 21 samples over 5 classes with per-thread bytes.

## 1.10.195 — 2026-12-24

### Changed

- Background/auto JFR is now a **rolling recording** with `maxAge=60 s` and
  `maxSize=32 MiB`, started with the background sampler and collected at export, instead
  of starting at trigger time. Auto profiles now contain safepoint/JIT events from
  before the trigger (important when the spike itself was caused by a safepoint or JIT
  compilation); disk/memory remain bounded.
- New `deepBackgroundJfrEvents` config key (default `true`) to disable background JFR.

### Verified

- Live Windows/Java: auto-capture via forced GC contained pre-trigger JIT events at
  offsets 54/68/2838 ms before a trigger at 4226 ms (JVM summary 1299 safepoints +
  97 compilations).

## 1.10.194 — 2026-12-24

Follow-up release from the 1.10.193 review.

### Changed

- Spike burst defaults to a 5 ms interval (was 1 ms) and follows the platform default
  thread dumper (Server thread on Paper) even when the profile uses `--thread *`, so it
  no longer dumps every thread at the moment the server is lagging.
- Background/auto-capture deep collection is configurable from `plugins/spark/config.json`:
  `deepBackgroundEnabled`, `deepBackgroundSpikeBurst`, `deepBackgroundSlowTickSamples`,
  `deepBackgroundWorldTracking` (plus existing `deepResolutionMs`, `deepProfileTag`);
  auto-capture monitor sampler uses the same settings.
- Auto-captured profiles now contain JFR safepoint/JIT events: a bounded recording starts
  at auto-trigger and is collected when the capture is exported; foreground profiles
  continue to record from start.
- HPROF reader replaced the 2 GiB-capped mapped buffer with a chunked 16 MiB stream
  reader using long positions (`HprofSource`), so `heap summary`/`heap diff` accept dumps
  larger than 2 GiB (heap still scales with graph size; compressed dumps unsupported).
  Verified identical counts on the 808 MB / 10M-object dump and with a sparse >2 GiB
  cross-chunk test.
- Async-profiler CPU-timer/perf failures now return a clear hint to use `--event wall`
  or enable `perf_event_open` on the host (in addition to restarting the background
  profiler).

### Verified

- Unit tests green (`HprofSourceTest` added). Live Windows/Java: auto-capture on forced GC
  saved a profile with 993 JFR events and `source=auto-jfr`; `--thread *` profile with a
  203 ms slow tick produced a 5 ms burst (401 samples) with all burst samples on the
  Server thread; streaming heap summary produced the same reachable/shallow numbers as
  the mapped reader.

## 1.10.193 — 2026-12-24

Initial DeepProfiler release: fork of [spark](https://github.com/lucko/spark) `1.10.191`
(`7296965`) for Paper 26.3.

### Fixed

- Plugin description in `plugin.yml` is quoted/colon-free so Paper 26.3 accepts the jar
  (`Invalid plugin.yml: mapping values are not allowed here`); the broken 1.10.192 build
  was never usable and was replaced by this release.

### Added

- Deep profile extension (`spark.DeepProfileData`, `SamplerData.deep_profile = 9`) with a
  unified timeline: GC events + memory-pool usage, ticks, world/entity/chunk/player
  samples, markers, triggers, JFR safepoint/JIT compilations.
- Per-tick histogram (p50/p95/p99/p99.9/max, >50/100/200/500 ms), slow ticks with
  attributed sample stacks, spike captures with pre-roll ring buffer, context events,
  world counts and high-rate post-spike burst.
- Sample buckets with configurable resolution, thread states (active vs wall, cores),
  native leaves, source/plugin/scheduler-task attribution.
- Execution event choice `--event wall|cpu|ctimer`; thread include/exclude regexes;
  improved JVM thread grouping.
- Allocation rate timeline/class histogram with stack/source attribution (`--alloc`,
  `--alloc-live-only`) and lock class/duration statistics (`--lock`).
- Extended metadata: runtime/JVM flags (redacted), cgroup, server settings, config
  SHA-256 hashes, plugin list, initial/final world snapshots, overhead counters.
- Auto-capture manager and commands (`/spark autoprofiler`): MSPT/TPS/GC/schedule
  triggers, pre-roll, post duration, retention, tags; `/spark deep status|marker`.
- `me.lucko.spark.api.deep.SparkProfiler` marker API with reflective Bukkit bridge.
- `spark-deep-cli`: `summary`, `timeline`, `diff`, `heap summary` (HPROF 1.0.2,
  Lengauer-Tarjan dominators/retained, static caches, classloader/plugin breakdown,
  allocation-profile correlation) and `heap diff`.
- DeepProfiler reference documentation (`docs/REFERENCE.md`).

### Fixed

- Failed foreground profiler start (for example `--event cpu` without CPU-timer support)
  now logs a clear error and restarts the background profiler instead of leaving the
  server without a profiler; argument validation no longer stops the background profiler.
- Allocation/lock profiles: thread-state active/wall metrics are marked `applicable=false`
  instead of reporting byte/nanosecond values as milliseconds/cores; metadata `event`
  is `alloc`/`lock` respectively.
- `me.lucko.spark` package frames are consistently attributed to the `spark` source.
- Paper 26.3 datapack statistics collection no longer calls relocated Adventure methods.

### Verified

- Unit tests green; live Paper 26.3-277 on Windows (Java engine) and Linux/WSL1
  (async-profiler 4.5: `wall`, `alloc`, contended `lock --thread *`, external markers);
  CPU/ctimer cannot run on WSL1 (missing `perf_event_open`/CPU timer) and need a real
  Linux kernel smoke test.
- 808 MB HPROF dump (~10M reachable objects): summary ~12–16 s, heap diff ~29 s with
  `-Xmx5G`.
