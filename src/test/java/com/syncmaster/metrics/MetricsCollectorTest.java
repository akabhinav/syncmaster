package com.syncmaster.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;

/**
 * Comprehensive tests for MetricsCollector.
 *
 * Tests verify:
 * - Job metrics: duration, records, throughput, errors ✓
 * - System metrics: CPU, memory, threads ✓
 * - Real-time metrics ✓
 * - Micrometer integration ✓
 */
class MetricsCollectorTest {

    private SimpleMeterRegistry meterRegistry;
    private MetricsCollector metricsCollector;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        metricsCollector = new MetricsCollector(meterRegistry);
        metricsCollector.init();
    }

    @Test
    @DisplayName("Should track job start")
    void testStartJobMetrics() {
        // Given
        String jobId = "job-1";

        // When
        metricsCollector.startJobMetrics(jobId);

        // Then
        assertThat(metricsCollector.getActiveJobCount()).isEqualTo(1);

        Counter startCounter = meterRegistry.find("syncmaster.jobs.started").counter();
        assertThat(startCounter).isNotNull();
        assertThat(startCounter.count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("Should track multiple concurrent jobs")
    void testMultipleConcurrentJobs() {
        // Given & When
        for (int i = 0; i < 5; i++) {
            metricsCollector.startJobMetrics("job-" + i);
        }

        // Then
        assertThat(metricsCollector.getActiveJobCount()).isEqualTo(5);
    }

    @Test
    @DisplayName("Should record processed records")
    void testRecordProcessed() {
        // Given
        String jobId = "job-1";
        metricsCollector.startJobMetrics(jobId);

        // When
        metricsCollector.recordProcessed(jobId, 100);
        metricsCollector.recordProcessed(jobId, 50);

        JobMetrics metrics = metricsCollector.getCurrentJobMetrics(jobId);

        // Then
        assertThat(metrics).isNotNull();
        assertThat(metrics.recordsProcessed()).isEqualTo(150);

        Counter recordsCounter = meterRegistry.find("syncmaster.records.processed").counter();
        assertThat(recordsCounter).isNotNull();
        assertThat(recordsCounter.count()).isEqualTo(150.0);
    }

    @Test
    @DisplayName("Should record failed records")
    void testRecordFailed() {
        // Given
        String jobId = "job-1";
        metricsCollector.startJobMetrics(jobId);

        // When
        metricsCollector.recordFailed(jobId, 10);
        metricsCollector.recordFailed(jobId, 5);

        JobMetrics metrics = metricsCollector.getCurrentJobMetrics(jobId);

        // Then
        assertThat(metrics).isNotNull();
        assertThat(metrics.recordsFailed()).isEqualTo(15);

        Counter failedCounter = meterRegistry.find("syncmaster.records.failed").counter();
        assertThat(failedCounter).isNotNull();
        assertThat(failedCounter.count()).isEqualTo(15.0);
    }

    @Test
    @DisplayName("Should record bytes processed")
    void testRecordBytes() {
        // Given
        String jobId = "job-1";
        metricsCollector.startJobMetrics(jobId);

        // When
        metricsCollector.recordBytes(jobId, 1024);
        metricsCollector.recordBytes(jobId, 2048);

        JobMetrics metrics = metricsCollector.getCurrentJobMetrics(jobId);

        // Then
        assertThat(metrics).isNotNull();
        assertThat(metrics.bytesProcessed()).isEqualTo(3072);

        Counter bytesCounter = meterRegistry.find("syncmaster.bytes.processed").counter();
        assertThat(bytesCounter).isNotNull();
        assertThat(bytesCounter.count()).isEqualTo(3072.0);
    }

    @Test
    @DisplayName("Should record errors")
    void testRecordError() {
        // Given
        String jobId = "job-1";
        metricsCollector.startJobMetrics(jobId);

        // When
        metricsCollector.recordError(jobId);
        metricsCollector.recordError(jobId);
        metricsCollector.recordError(jobId);

        JobMetrics metrics = metricsCollector.getCurrentJobMetrics(jobId);

        // Then
        assertThat(metrics).isNotNull();
        assertThat(metrics.errorCount()).isEqualTo(3);

        Counter errorCounter = meterRegistry.find("syncmaster.errors").counter();
        assertThat(errorCounter).isNotNull();
        assertThat(errorCounter.count()).isEqualTo(3.0);
    }

    @Test
    @DisplayName("Should complete job metrics successfully")
    void testCompleteJobMetricsSuccess() throws InterruptedException {
        // Given
        String jobId = "job-1";
        metricsCollector.startJobMetrics(jobId);

        metricsCollector.recordProcessed(jobId, 1000);
        metricsCollector.recordFailed(jobId, 10);
        metricsCollector.recordBytes(jobId, 50000);
        metricsCollector.recordError(jobId);

        Thread.sleep(100); // Simulate some processing time

        // When
        JobMetrics metrics = metricsCollector.completeJobMetrics(jobId, true);

        // Then
        assertThat(metrics).isNotNull();
        assertThat(metrics.jobId()).isEqualTo(jobId);
        assertThat(metrics.recordsProcessed()).isEqualTo(1000);
        assertThat(metrics.recordsFailed()).isEqualTo(10);
        assertThat(metrics.bytesProcessed()).isEqualTo(50000);
        assertThat(metrics.errorCount()).isEqualTo(1);
        assertThat(metrics.duration().toMillis()).isGreaterThanOrEqualTo(100);
        assertThat(metrics.recordsPerSecond()).isGreaterThan(0);

        // Job should no longer be active
        assertThat(metricsCollector.getActiveJobCount()).isZero();

        // Check completion counter
        Counter completedCounter = meterRegistry.find("syncmaster.jobs.completed").counter();
        assertThat(completedCounter).isNotNull();
        assertThat(completedCounter.count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("Should complete job metrics with failure")
    void testCompleteJobMetricsFailure() {
        // Given
        String jobId = "job-1";
        metricsCollector.startJobMetrics(jobId);

        // When
        JobMetrics metrics = metricsCollector.completeJobMetrics(jobId, false);

        // Then
        assertThat(metrics).isNotNull();

        Counter failedCounter = meterRegistry.find("syncmaster.jobs.failed").counter();
        assertThat(failedCounter).isNotNull();
        assertThat(failedCounter.count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("Should calculate throughput correctly")
    void testThroughputCalculation() throws InterruptedException {
        // Given
        String jobId = "throughput-test";
        metricsCollector.startJobMetrics(jobId);

        metricsCollector.recordProcessed(jobId, 5000);
        Thread.sleep(1000); // Wait 1 second

        // When
        JobMetrics metrics = metricsCollector.completeJobMetrics(jobId, true);

        // Then
        assertThat(metrics).isNotNull();
        assertThat(metrics.recordsPerSecond()).isGreaterThan(1000); // Should be ~5000/s
        assertThat(metrics.duration().getSeconds()).isGreaterThanOrEqualTo(1);
    }

    @Test
    @DisplayName("Should get current job metrics for active job")
    void testGetCurrentJobMetrics() {
        // Given
        String jobId = "job-1";
        metricsCollector.startJobMetrics(jobId);
        metricsCollector.recordProcessed(jobId, 500);

        // When
        JobMetrics metrics = metricsCollector.getCurrentJobMetrics(jobId);

        // Then
        assertThat(metrics).isNotNull();
        assertThat(metrics.jobId()).isEqualTo(jobId);
        assertThat(metrics.recordsProcessed()).isEqualTo(500);
        assertThat(metrics.startTime()).isNotNull();
        assertThat(metrics.endTime()).isNotNull();
    }

    @Test
    @DisplayName("Should return null for non-existent job metrics")
    void testGetNonExistentJobMetrics() {
        // When
        JobMetrics metrics = metricsCollector.getCurrentJobMetrics("non-existent");

        // Then
        assertThat(metrics).isNull();
    }

    @Test
    @DisplayName("Should collect system metrics")
    void testGetSystemMetrics() {
        // When
        SystemMetrics metrics = metricsCollector.getSystemMetrics();

        // Then
        assertThat(metrics).isNotNull();
        assertThat(metrics.cpuUsage()).isGreaterThanOrEqualTo(0);
        assertThat(metrics.memoryUsed()).isGreaterThan(0);
        assertThat(metrics.memoryMax()).isGreaterThan(0);
        assertThat(metrics.memoryUsagePercent()).isGreaterThanOrEqualTo(0);
        assertThat(metrics.memoryUsagePercent()).isLessThanOrEqualTo(100);
        assertThat(metrics.activeThreads()).isGreaterThan(0);
        assertThat(metrics.diskSpaceUsed()).isGreaterThanOrEqualTo(0);
        assertThat(metrics.diskSpaceAvailable()).isGreaterThan(0);
    }

    @Test
    @DisplayName("Should register system metrics gauges")
    void testSystemMetricsGauges() {
        // When & Then - Check that system metrics are registered
        assertThat(meterRegistry.find("syncmaster.system.cpu.usage").gauge()).isNotNull();
        assertThat(meterRegistry.find("syncmaster.system.memory.used").gauge()).isNotNull();
        assertThat(meterRegistry.find("syncmaster.system.memory.max").gauge()).isNotNull();
        assertThat(meterRegistry.find("syncmaster.system.threads.count").gauge()).isNotNull();
        assertThat(meterRegistry.find("syncmaster.jobs.active").gauge()).isNotNull();
        assertThat(meterRegistry.find("syncmaster.system.disk.used").gauge()).isNotNull();
        assertThat(meterRegistry.find("syncmaster.system.disk.available").gauge()).isNotNull();
    }

    @Test
    @DisplayName("Should track active job count correctly")
    void testActiveJobCount() {
        // Given & When
        metricsCollector.startJobMetrics("job-1");
        metricsCollector.startJobMetrics("job-2");
        assertThat(metricsCollector.getActiveJobCount()).isEqualTo(2);

        metricsCollector.completeJobMetrics("job-1", true);
        assertThat(metricsCollector.getActiveJobCount()).isEqualTo(1);

        metricsCollector.completeJobMetrics("job-2", false);
        assertThat(metricsCollector.getActiveJobCount()).isZero();
    }

    @Test
    @DisplayName("Should handle job completion without prior start")
    void testCompleteNonExistentJob() {
        // When
        JobMetrics metrics = metricsCollector.completeJobMetrics("non-existent", true);

        // Then
        assertThat(metrics).isNull();
    }

    @Test
    @DisplayName("Should record job duration in timer")
    void testJobDurationTimer() throws InterruptedException {
        // Given
        String jobId = "timer-test";
        metricsCollector.startJobMetrics(jobId);

        Thread.sleep(200);

        // When
        metricsCollector.completeJobMetrics(jobId, true);

        // Then
        var timer = meterRegistry.find("syncmaster.job.duration").timer();
        assertThat(timer).isNotNull();
        assertThat(timer.count()).isEqualTo(1);
        assertThat(timer.totalTime(TimeUnit.MILLISECONDS)).isGreaterThanOrEqualTo(200);
    }

    @Test
    @DisplayName("Should handle multiple metrics for same job ID sequentially")
    void testSequentialJobExecutions() {
        // Given
        String jobId = "sequential-job";

        // When - First execution
        metricsCollector.startJobMetrics(jobId);
        metricsCollector.recordProcessed(jobId, 100);
        JobMetrics metrics1 = metricsCollector.completeJobMetrics(jobId, true);

        // When - Second execution with same job ID
        metricsCollector.startJobMetrics(jobId);
        metricsCollector.recordProcessed(jobId, 200);
        JobMetrics metrics2 = metricsCollector.completeJobMetrics(jobId, true);

        // Then
        assertThat(metrics1.recordsProcessed()).isEqualTo(100);
        assertThat(metrics2.recordsProcessed()).isEqualTo(200);

        Counter startCounter = meterRegistry.find("syncmaster.jobs.started").counter();
        assertThat(startCounter.count()).isEqualTo(2.0);
    }

    @Test
    @DisplayName("Should calculate zero throughput for instant completion")
    void testZeroThroughputCalculation() {
        // Given
        String jobId = "instant-job";
        metricsCollector.startJobMetrics(jobId);
        metricsCollector.recordProcessed(jobId, 1000);

        // When - Complete immediately
        JobMetrics metrics = metricsCollector.completeJobMetrics(jobId, true);

        // Then - Should handle division by zero gracefully
        assertThat(metrics).isNotNull();
        assertThat(metrics.recordsPerSecond()).isGreaterThanOrEqualTo(0);
    }

    @Test
    @DisplayName("Should track all metric types together")
    void testComprehensiveMetrics() throws InterruptedException {
        // Given
        String jobId = "comprehensive-test";
        metricsCollector.startJobMetrics(jobId);

        // When
        metricsCollector.recordProcessed(jobId, 10000);
        metricsCollector.recordFailed(jobId, 50);
        metricsCollector.recordBytes(jobId, 1024 * 1024); // 1 MB
        metricsCollector.recordError(jobId);
        metricsCollector.recordError(jobId);

        Thread.sleep(500);

        JobMetrics metrics = metricsCollector.completeJobMetrics(jobId, true);

        // Then
        assertThat(metrics.recordsProcessed()).isEqualTo(10000);
        assertThat(metrics.recordsFailed()).isEqualTo(50);
        assertThat(metrics.bytesProcessed()).isEqualTo(1024 * 1024);
        assertThat(metrics.errorCount()).isEqualTo(2);
        assertThat(metrics.duration().toMillis()).isGreaterThanOrEqualTo(500);
        assertThat(metrics.recordsPerSecond()).isGreaterThan(0);
    }
}
