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

package me.lucko.spark.common.sampler.async;

import me.lucko.spark.common.SparkPlatform;
import me.lucko.spark.common.platform.PlatformInfo;
import me.lucko.spark.common.sampler.AbstractSampler;
import me.lucko.spark.common.sampler.SamplerMode;
import me.lucko.spark.common.sampler.SamplerSettings;
import me.lucko.spark.common.sampler.SamplerType;
import me.lucko.spark.common.sampler.window.ProfilingWindowUtils;
import me.lucko.spark.common.tick.TickHook;
import me.lucko.spark.common.util.SparkScheduledThreadPoolExecutor;
import me.lucko.spark.common.util.SparkThreadFactory;
import me.lucko.spark.common.util.TimeUtil;
import me.lucko.spark.common.ws.SamplerViewerSocket;
import me.lucko.spark.proto.SparkSamplerProtos.SamplerData;

import java.util.Locale;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;
import java.util.logging.Level;

/**
 * A sampler implementation using async-profiler.
 */
public class AsyncSampler extends AbstractSampler {

    /** Function to collect and measure samples - either execution or allocation */
    private final SampleCollector<?> sampleCollector;

    /** Object that provides access to the async-profiler API */
    private final AsyncProfilerAccess profilerAccess;

    /** Responsible for aggregating and then outputting collected sampling data */
    private final AsyncDataAggregator dataAggregator;

    /** Whether to force the sampler to use monotonic/nano time */
    private final boolean forceNanoTime;

    /** Mutex for the current profiler job */
    private final Object[] currentJobMutex = new Object[0];

    /** Current profiler job */
    private volatile AsyncProfilerJob currentJob;

    /** The executor used for scheduling and management */
    private final ScheduledExecutorService scheduler;
    private ScheduledFuture<?> timeoutTask;

    /** The task to send statistics to the viewer socket */
    private ScheduledFuture<?> socketStatisticsTask;

    public AsyncSampler(SparkPlatform platform, SamplerSettings settings, SampleCollector<?> collector) {
        // Deep profiling needs sample timestamps on the System.nanoTime() clock even
        // outside --only-ticks-over mode, so always use async-profiler's monotonic clock.
        this(platform, settings, collector, new AsyncDataAggregator(settings.threadGrouper(), settings.ignoreSleeping()), true);
    }

    public AsyncSampler(SparkPlatform platform, SamplerSettings settings, SampleCollector<?> collector, int tickLengthThreshold) {
        this(platform, settings, collector, new TickedAsyncDataAggregator(settings.threadGrouper(), settings.ignoreSleeping(), platform.getTickReporter(), tickLengthThreshold), true);
    }

    private AsyncSampler(SparkPlatform platform, SamplerSettings settings, SampleCollector<?> collector, AsyncDataAggregator dataAggregator, boolean forceNanoTime) {
        super(platform, settings);
        this.sampleCollector = collector;
        this.dataAggregator = dataAggregator;
        this.forceNanoTime = forceNanoTime;
        this.profilerAccess = AsyncProfilerAccess.getInstance(platform);
        this.scheduler = new SparkScheduledThreadPoolExecutor(1, new SparkThreadFactory("spark-async-sampler-worker", false));
    }

    /**
     * Starts the profiler.
     */
    @Override
    public synchronized void start() {
        checkAlreadyRunning();
        super.start();

        TickHook tickHook = this.platform.getTickHook();
        if (tickHook != null) {
            this.windowStatisticsCollector.startCountingTicks(tickHook);
        }

        int window = ProfilingWindowUtils.monotonicTimeToWindow(this.startTime);

        AsyncProfilerJob job = this.profilerAccess.startNewProfilerJob();
        job.init(this.platform, this.sampleCollector, this.threadDumper, window, this.background, this.forceNanoTime, this.deepCollector);
        job.start();
        this.currentJob = job;
        this.windowStatisticsCollector.recordWindowStartTime(window);

        // rotate the sampler job to put data into a new window
        boolean shouldNotRotate = this.sampleCollector instanceof SampleCollector.Allocation && ((SampleCollector.Allocation) this.sampleCollector).isLiveOnly();
        if (!shouldNotRotate) {
            this.scheduler.scheduleAtFixedRate(
                    this::rotateProfilerJob,
                    ProfilingWindowUtils.WINDOW_SIZE_SECONDS,
                    ProfilingWindowUtils.WINDOW_SIZE_SECONDS,
                    TimeUnit.SECONDS
            );
        }

        recordInitialGcStats();
        scheduleTimeout();
    }

    private void rotateProfilerJob() {
        try {
            synchronized (this.currentJobMutex) {
                AsyncProfilerJob previousJob = this.currentJob;
                if (previousJob == null) {
                    return;
                }

                this.currentJob = null;
                try {
                    // stop the previous job
                    previousJob.stop();
                } catch (Exception e) {
                    this.platform.getPlugin().log(Level.WARNING, "Failed to stop previous profiler job", e);
                }

                // start a new job
                int window = previousJob.getWindow() + 1;
                AsyncProfilerJob newJob = this.profilerAccess.startNewProfilerJob();
                newJob.init(this.platform, this.sampleCollector, this.threadDumper, window, this.background, this.forceNanoTime, this.deepCollector);
                newJob.start();
                this.currentJob = newJob;
                this.windowStatisticsCollector.recordWindowStartTime(window);

                // collect statistics for the previous window
                try {
                    this.windowStatisticsCollector.measureNow(previousJob.getWindow());
                } catch (Exception e) {
                    this.platform.getPlugin().log(Level.WARNING, "Failed to measure window statistics", e);
                }

                // aggregate the output of the previous job
                previousJob.aggregate(this.dataAggregator);

                // prune data older than the history size
                IntPredicate predicate = ProfilingWindowUtils.keepHistoryBefore(window);
                this.dataAggregator.pruneData(predicate);
                this.windowStatisticsCollector.pruneStatistics(predicate);
                if (this.deepCollector != null) {
                    long cutoff = this.deepCollector.currentOffsetMs() -
                            (ProfilingWindowUtils.HISTORY_SIZE * (long) ProfilingWindowUtils.WINDOW_SIZE_MILLIS);
                    if (cutoff > 0) {
                        this.deepCollector.pruneBefore(cutoff);
                    }
                }

                this.scheduler.execute(this::processWindowRotate);
            }
        } catch (Throwable e) {
            this.platform.getPlugin().log(Level.WARNING, "Exception occurred while rotating profiler job", e);
            if (this.currentJob == null) {
                completeFromWorker(e);
            }
        }
    }

    private void scheduleTimeout() {
        if (this.autoEndTime == -1) {
            return;
        }

        long delay = this.autoEndTime - TimeUtil.monotonicCurrentTimeMillis();
        this.timeoutTask = this.scheduler.schedule(() -> completeFromWorker(null),
                Math.max(0L, delay), TimeUnit.MILLISECONDS);
    }

    private void checkAlreadyRunning() {
        AsyncProfilerJob activeJob = AsyncProfilerJob.getActiveJob();
        if (activeJob == null) {
            return;
        }

        SparkPlatform activeJobPlatform = activeJob.getPlatform();
        if (activeJobPlatform != null && activeJobPlatform != this.platform) {
            PlatformInfo.Type thisPlatformType = this.platform.getPlugin().getPlatformInfo().getType();
            PlatformInfo.Type activePlatformType = activeJobPlatform.getPlugin().getPlatformInfo().getType();

            if (thisPlatformType != activePlatformType) {
                throw new UnsupportedOperationException(
                        "A profiler is already running on the " + activePlatformType.name().toLowerCase(Locale.ROOT) + " side. " +
                        "You need to stop it (using /" + activeJobPlatform.getPlugin().getCommandName() + " profiler cancel) " +
                        "before you can start one on the " + thisPlatformType.name().toLowerCase(Locale.ROOT) + " side."
                );
            }
        }

        throw new UnsupportedOperationException("A profiler is already running.");
    }

    /**
     * Stops the profiler.
     */
    @Override
    protected void stopSampler(boolean cancelled) {
        if (this.timeoutTask != null) {
            this.timeoutTask.cancel(false);
        }
        if (this.socketStatisticsTask != null) {
            this.socketStatisticsTask.cancel(false);
        }

        try {
            synchronized (this.currentJobMutex) {
                AsyncProfilerJob job = this.currentJob;
                this.currentJob = null;
                try {
                    if (job != null) {
                        job.stop();
                    }
                } finally {
                    super.stopSampler(cancelled);
                }
                if (job != null) {
                    if (cancelled) {
                        job.deleteOutputFile();
                    } else {
                        this.windowStatisticsCollector.measureNow(job.getWindow());
                        job.aggregate(this.dataAggregator);
                    }
                }
            }
        } finally {
            this.scheduler.shutdown();
            this.dataAggregator.close();
        }
    }

    @Override
    public void attachSocket(SamplerViewerSocket socket) {
        super.attachSocket(socket);

        if (this.socketStatisticsTask == null) {
            this.socketStatisticsTask = this.scheduler.scheduleAtFixedRate(this::sendStatisticsToSocket, 10, 10, TimeUnit.SECONDS);
        }
    }

    @Override
    public SamplerType getType() {
        return SamplerType.ASYNC;
    }

    @Override
    public String getLibraryVersion() {
        return this.profilerAccess.getVersion();
    }

    @Override
    public SamplerMode getMode() {
        return this.sampleCollector.getMode();
    }

    @Override
    public SamplerData toProto(SparkPlatform platform, ExportProps exportProps) {
        SamplerData.Builder proto = SamplerData.newBuilder();
        if (exportProps.channelInfo() != null) {
            proto.setChannelInfo(exportProps.channelInfo());
        }
        writeMetadataToProto(proto, platform, exportProps.creator(), exportProps.comment(), this.dataAggregator);
        writeDataToProto(proto, this.dataAggregator, AsyncNodeExporter::new, exportProps.classSourceLookup().get(), platform::createClassFinder);
        return proto.build();
    }

}
