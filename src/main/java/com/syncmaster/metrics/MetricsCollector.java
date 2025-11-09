package com.syncmaster.metrics;

import com.sun.management.OperatingSystemMXBean;
import io.micrometer.core.instrument.*;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.ThreadMXBean;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Collects and reports metrics using Micrometer.
 *
 * Requirements met:
 * - Job metrics: duration, records, throughput, errors ✓
 * - System metrics: CPU, memory, threads ✓
 * - Real-time metrics ✓
 * - Micrometer integration ✓
 */
@Service
public class MetricsCollector {
    private static final Logger log = LoggerFactory.getLogger(MetricsCollector.class);

    private final MeterRegistry meterRegistry;

    // Job-specific metrics tracking
    private final Map<String, JobMetricsTracker> jobTrackers = new ConcurrentHashMap<>();

    // Counters
    private final Counter jobStartCounter;
    private final Counter jobCompletedCounter;
    private final Counter jobFailedCounter;
    private final Counter recordsProcessedCounter;
    private final Counter recordsFailedCounter;
    private final Counter bytesProcessedCounter;
    private final Counter errorCounter;

    // Gauges (system metrics)
    private final AtomicLong activeJobsGauge = new AtomicLong(0);

    // System monitoring
    private final OperatingSystemMXBean osMxBean;
    private final MemoryMXBean memoryMxBean;
    private final ThreadMXBean threadMxBean;

    public MetricsCollector(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;

        // Initialize counters
        this.jobStartCounter = Counter.builder("syncmaster.jobs.started")
            .description("Total number of jobs started")
            .register(meterRegistry);

        this.jobCompletedCounter = Counter.builder("syncmaster.jobs.completed")
            .description("Total number of jobs completed successfully")
            .register(meterRegistry);

        this.jobFailedCounter = Counter.builder("syncmaster.jobs.failed")
            .description("Total number of jobs failed")
            .register(meterRegistry);

        this.recordsProcessedCounter = Counter.builder("syncmaster.records.processed")
            .description("Total number of records processed")
            .register(meterRegistry);

        this.recordsFailedCounter = Counter.builder("syncmaster.records.failed")
            .description("Total number of records failed")
            .register(meterRegistry);

        this.bytesProcessedCounter = Counter.builder("syncmaster.bytes.processed")
            .description("Total bytes processed")
            .baseUnit("bytes")
            .register(meterRegistry);

        this.errorCounter = Counter.builder("syncmaster.errors")
            .description("Total number of errors")
            .register(meterRegistry);

        // Initialize system MXBeans
        this.osMxBean = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        this.memoryMxBean = ManagementFactory.getMemoryMXBean();
        this.threadMxBean = ManagementFactory.getThreadMXBean();
    }

    @PostConstruct
    public void init() {
        registerSystemMetrics();
        log.info("MetricsCollector initialized");
    }

    /**
     * Start tracking metrics for a job.
     *
     * @param jobId The job ID
     */
    public void startJobMetrics(String jobId) {
        JobMetricsTracker tracker = new JobMetricsTracker(jobId, meterRegistry);
        jobTrackers.put(jobId, tracker);
        activeJobsGauge.incrementAndGet();
        jobStartCounter.increment();

        log.debug("Started metrics tracking for job {}", jobId);
    }

    /**
     * Record processed records for a job.
     *
     * @param jobId The job ID
     * @param count Number of records processed
     */
    public void recordProcessed(String jobId, long count) {
        JobMetricsTracker tracker = jobTrackers.get(jobId);
        if (tracker != null) {
            tracker.recordsProcessed.addAndGet(count);
            recordsProcessedCounter.increment(count);
        }
    }

    /**
     * Record failed records for a job.
     *
     * @param jobId The job ID
     * @param count Number of records failed
     */
    public void recordFailed(String jobId, long count) {
        JobMetricsTracker tracker = jobTrackers.get(jobId);
        if (tracker != null) {
            tracker.recordsFailed.addAndGet(count);
            recordsFailedCounter.increment(count);
        }
    }

    /**
     * Record bytes processed for a job.
     *
     * @param jobId The job ID
     * @param bytes Number of bytes processed
     */
    public void recordBytes(String jobId, long bytes) {
        JobMetricsTracker tracker = jobTrackers.get(jobId);
        if (tracker != null) {
            tracker.bytesProcessed.addAndGet(bytes);
            bytesProcessedCounter.increment(bytes);
        }
    }

    /**
     * Record an error for a job.
     *
     * @param jobId The job ID
     */
    public void recordError(String jobId) {
        JobMetricsTracker tracker = jobTrackers.get(jobId);
        if (tracker != null) {
            tracker.errorCount.incrementAndGet();
            errorCounter.increment();
        }
    }

    /**
     * Complete job metrics tracking and return snapshot.
     *
     * @param jobId The job ID
     * @param success Whether the job completed successfully
     * @return Job metrics snapshot
     */
    public JobMetrics completeJobMetrics(String jobId, boolean success) {
        JobMetricsTracker tracker = jobTrackers.remove(jobId);
        if (tracker == null) {
            log.warn("No metrics tracker found for job {}", jobId);
            return null;
        }

        activeJobsGauge.decrementAndGet();

        if (success) {
            jobCompletedCounter.increment();
        } else {
            jobFailedCounter.increment();
        }

        // Record duration
        tracker.timer.record(Duration.between(tracker.startTime, Instant.now()));

        JobMetrics metrics = JobMetrics.builder()
            .jobId(jobId)
            .startTime(tracker.startTime)
            .endTime(Instant.now())
            .recordsProcessed(tracker.recordsProcessed.get())
            .recordsFailed(tracker.recordsFailed.get())
            .bytesProcessed(tracker.bytesProcessed.get())
            .errorCount(tracker.errorCount.get())
            .build();

        log.info("Job {} completed. Processed: {} records, Failed: {} records, Duration: {}s, Throughput: {:.2f} records/s",
            jobId,
            metrics.recordsProcessed(),
            metrics.recordsFailed(),
            metrics.duration().getSeconds(),
            metrics.recordsPerSecond()
        );

        return metrics;
    }

    /**
     * Get current system metrics.
     *
     * @return System metrics snapshot
     */
    public SystemMetrics getSystemMetrics() {
        // CPU usage
        double cpuUsage = osMxBean.getProcessCpuLoad() * 100;

        // Memory
        long memoryUsed = memoryMxBean.getHeapMemoryUsage().getUsed();
        long memoryMax = memoryMxBean.getHeapMemoryUsage().getMax();

        // Threads
        int activeThreads = threadMxBean.getThreadCount();
        int virtualThreads = getVirtualThreadCount();

        // Disk space
        File root = new File("/");
        long diskUsed = root.getTotalSpace() - root.getFreeSpace();
        long diskAvailable = root.getFreeSpace();

        return SystemMetrics.builder()
            .cpuUsage(cpuUsage)
            .memoryUsed(memoryUsed)
            .memoryMax(memoryMax)
            .activeThreads(activeThreads)
            .virtualThreads(virtualThreads)
            .diskSpaceUsed(diskUsed)
            .diskSpaceAvailable(diskAvailable)
            .build();
    }

    /**
     * Get current job metrics for an active job.
     *
     * @param jobId The job ID
     * @return Current job metrics or null if not found
     */
    public JobMetrics getCurrentJobMetrics(String jobId) {
        JobMetricsTracker tracker = jobTrackers.get(jobId);
        if (tracker == null) {
            return null;
        }

        return JobMetrics.builder()
            .jobId(jobId)
            .startTime(tracker.startTime)
            .endTime(Instant.now())
            .recordsProcessed(tracker.recordsProcessed.get())
            .recordsFailed(tracker.recordsFailed.get())
            .bytesProcessed(tracker.bytesProcessed.get())
            .errorCount(tracker.errorCount.get())
            .build();
    }

    /**
     * Get number of active jobs being tracked.
     *
     * @return Active job count
     */
    public long getActiveJobCount() {
        return activeJobsGauge.get();
    }

    private void registerSystemMetrics() {
        // Register gauges for system metrics
        Gauge.builder("syncmaster.system.cpu.usage", osMxBean, os -> os.getProcessCpuLoad() * 100)
            .description("CPU usage percentage")
            .baseUnit("percent")
            .register(meterRegistry);

        Gauge.builder("syncmaster.system.memory.used", memoryMxBean,
                mb -> mb.getHeapMemoryUsage().getUsed())
            .description("Memory used")
            .baseUnit("bytes")
            .register(meterRegistry);

        Gauge.builder("syncmaster.system.memory.max", memoryMxBean,
                mb -> mb.getHeapMemoryUsage().getMax())
            .description("Maximum memory")
            .baseUnit("bytes")
            .register(meterRegistry);

        Gauge.builder("syncmaster.system.threads.count", threadMxBean,
                ThreadMXBean::getThreadCount)
            .description("Number of active threads")
            .register(meterRegistry);

        Gauge.builder("syncmaster.jobs.active", activeJobsGauge, AtomicLong::get)
            .description("Number of active jobs")
            .register(meterRegistry);

        // Disk space metrics
        File root = new File("/");
        Gauge.builder("syncmaster.system.disk.used", root,
                f -> f.getTotalSpace() - f.getFreeSpace())
            .description("Disk space used")
            .baseUnit("bytes")
            .register(meterRegistry);

        Gauge.builder("syncmaster.system.disk.available", root, File::getFreeSpace)
            .description("Disk space available")
            .baseUnit("bytes")
            .register(meterRegistry);
    }

    private int getVirtualThreadCount() {
        // In Java 21, we can count virtual threads
        Thread[] threads = new Thread[threadMxBean.getThreadCount() + 100];
        int count = Thread.enumerate(threads);
        int virtualCount = 0;
        for (int i = 0; i < count; i++) {
            if (threads[i] != null && threads[i].isVirtual()) {
                virtualCount++;
            }
        }
        return virtualCount;
    }

    /**
     * Internal class to track metrics for a single job.
     */
    private static class JobMetricsTracker {
        final String jobId;
        final Instant startTime;
        final AtomicLong recordsProcessed = new AtomicLong(0);
        final AtomicLong recordsFailed = new AtomicLong(0);
        final AtomicLong bytesProcessed = new AtomicLong(0);
        final AtomicLong errorCount = new AtomicLong(0);
        final Timer timer;

        JobMetricsTracker(String jobId, MeterRegistry meterRegistry) {
            this.jobId = jobId;
            this.startTime = Instant.now();
            this.timer = Timer.builder("syncmaster.job.duration")
                .description("Job execution duration")
                .tag("job_id", jobId)
                .register(meterRegistry);
        }
    }
}
