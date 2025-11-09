package com.syncmaster.scheduler;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.quartz.SchedulerException;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

class SyncSchedulerTest {

    private SyncScheduler scheduler;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() throws SchedulerException {
        meterRegistry = new SimpleMeterRegistry();
        scheduler = new SyncScheduler(meterRegistry);
        scheduler.init();
    }

    @AfterEach
    void tearDown() {
        scheduler.shutdown();
    }

    // ==================== CRON SCHEDULING TESTS ====================

    @Test
    void testScheduleCronJob() {
        AtomicInteger executionCount = new AtomicInteger(0);

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionCount.incrementAndGet();
        };

        // Schedule job to run every second
        SyncScheduler.ScheduledJobInfo jobInfo = scheduler.scheduleCron(
            "cron-test-1",
            "0/1 * * * * ?", // Every second
            action,
            "UTC"
        );

        assertThat(jobInfo).isNotNull();
        assertThat(jobInfo.jobId()).isEqualTo("cron-test-1");
        assertThat(jobInfo.scheduleType()).isEqualTo(SyncScheduler.ScheduleType.CRON);
        assertThat(jobInfo.status()).isEqualTo(SyncScheduler.ScheduleStatus.SCHEDULED);

        // Wait for job to execute at least once
        Awaitility.await()
            .atMost(Duration.ofSeconds(3))
            .until(() -> executionCount.get() > 0);

        assertThat(executionCount.get()).isGreaterThan(0);
    }

    @Test
    void testScheduleCronWithTimezone() {
        AtomicInteger executionCount = new AtomicInteger(0);

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionCount.incrementAndGet();
        };

        // Schedule with different timezone
        SyncScheduler.ScheduledJobInfo jobInfo = scheduler.scheduleCron(
            "cron-tz-test",
            "0/1 * * * * ?",
            action,
            "America/New_York"
        );

        assertThat(jobInfo.timezone().getId()).isEqualTo("America/New_York");

        Awaitility.await()
            .atMost(Duration.ofSeconds(3))
            .until(() -> executionCount.get() > 0);
    }

    // ==================== INTERVAL SCHEDULING TESTS ====================

    @Test
    void testScheduleIntervalJob() {
        AtomicInteger executionCount = new AtomicInteger(0);

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionCount.incrementAndGet();
        };

        SyncScheduler.ScheduledJobInfo jobInfo = scheduler.scheduleInterval(
            "interval-test-1",
            1, // Every 1 second
            action
        );

        assertThat(jobInfo).isNotNull();
        assertThat(jobInfo.scheduleType()).isEqualTo(SyncScheduler.ScheduleType.INTERVAL);

        // Wait for multiple executions
        Awaitility.await()
            .atMost(Duration.ofSeconds(4))
            .until(() -> executionCount.get() >= 2);

        assertThat(executionCount.get()).isGreaterThanOrEqualTo(2);
    }

    @Test
    void testScheduleIntervalWithDelay() {
        AtomicInteger executionCount = new AtomicInteger(0);
        long startTime = System.currentTimeMillis();

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionCount.incrementAndGet();
        };

        scheduler.scheduleInterval(
            "interval-delay-test",
            1,
            action,
            2 // 2 second initial delay
        );

        // Should not execute immediately
        assertThat(executionCount.get()).isEqualTo(0);

        // Wait for execution after delay
        Awaitility.await()
            .atMost(Duration.ofSeconds(4))
            .until(() -> executionCount.get() > 0);

        long firstExecutionTime = System.currentTimeMillis() - startTime;
        assertThat(firstExecutionTime).isGreaterThanOrEqualTo(2000); // At least 2 seconds delay
    }

    // ==================== ONE-TIME SCHEDULING TESTS ====================

    @Test
    void testScheduleOneTimeJob() {
        AtomicInteger executionCount = new AtomicInteger(0);

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionCount.incrementAndGet();
        };

        Instant executeAt = Instant.now().plus(1, ChronoUnit.SECONDS);

        SyncScheduler.ScheduledJobInfo jobInfo = scheduler.scheduleOneTime(
            "onetime-test-1",
            executeAt,
            action
        );

        assertThat(jobInfo.scheduleType()).isEqualTo(SyncScheduler.ScheduleType.ONE_TIME);
        assertThat(executionCount.get()).isEqualTo(0);

        // Wait for execution
        Awaitility.await()
            .atMost(Duration.ofSeconds(3))
            .until(() -> executionCount.get() > 0);

        assertThat(executionCount.get()).isEqualTo(1);

        // Wait a bit more to ensure it doesn't execute again
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        assertThat(executionCount.get()).isEqualTo(1); // Should still be 1
    }

    // ==================== PRIORITY SCHEDULING TESTS ====================

    @Test
    void testScheduleWithPriority() {
        AtomicInteger executionCount = new AtomicInteger(0);

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionCount.incrementAndGet();
        };

        SyncScheduler.ScheduledJobInfo jobInfo = scheduler.scheduleWithPriority(
            "priority-test-1",
            "0/1 * * * * ?",
            action,
            SyncScheduler.JobPriority.HIGH,
            "UTC"
        );

        assertThat(jobInfo.priority()).isEqualTo(SyncScheduler.JobPriority.HIGH);

        Awaitility.await()
            .atMost(Duration.ofSeconds(3))
            .until(() -> executionCount.get() > 0);
    }

    @Test
    void testMultiplePriorities() {
        SyncScheduler.ScheduledJobAction action = jobId -> {};

        scheduler.scheduleWithPriority("critical-job", "0/5 * * * * ?", action,
            SyncScheduler.JobPriority.CRITICAL, "UTC");

        scheduler.scheduleWithPriority("high-job", "0/5 * * * * ?", action,
            SyncScheduler.JobPriority.HIGH, "UTC");

        scheduler.scheduleWithPriority("normal-job", "0/5 * * * * ?", action,
            SyncScheduler.JobPriority.NORMAL, "UTC");

        scheduler.scheduleWithPriority("low-job", "0/5 * * * * ?", action,
            SyncScheduler.JobPriority.LOW, "UTC");

        List<SyncScheduler.ScheduledJobInfo> jobs = scheduler.getAllJobs();
        assertThat(jobs).hasSize(4);
    }

    // ==================== DEPENDENCY MANAGEMENT TESTS ====================

    @Test
    void testAddDependency() {
        scheduler.addDependency("job-a", "job-b");

        Set<String> deps = scheduler.getDependencies("job-b");
        assertThat(deps).contains("job-a");
    }

    @Test
    void testRemoveDependency() {
        scheduler.addDependency("job-a", "job-b");
        scheduler.removeDependency("job-a", "job-b");

        Set<String> deps = scheduler.getDependencies("job-b");
        assertThat(deps).isEmpty();
    }

    @Test
    void testCanExecuteWithoutDependencies() {
        boolean canExecute = scheduler.canExecute("job-without-deps");
        assertThat(canExecute).isTrue();
    }

    @Test
    void testCanExecuteWithUnsatisfiedDependencies() {
        AtomicInteger executionCount = new AtomicInteger(0);

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionCount.incrementAndGet();
        };

        // Schedule job-a
        scheduler.scheduleOneTime("job-a", Instant.now().plus(10, ChronoUnit.SECONDS), action);

        // Schedule job-b that depends on job-a
        scheduler.addDependency("job-a", "job-b");

        // job-b cannot execute yet because job-a hasn't completed
        boolean canExecute = scheduler.canExecute("job-b");
        assertThat(canExecute).isFalse();
    }

    @Test
    void testCanExecuteWithSatisfiedDependencies() {
        CountDownLatch latch = new CountDownLatch(1);

        SyncScheduler.ScheduledJobAction actionA = jobId -> {
            latch.countDown();
        };

        SyncScheduler.ScheduledJobAction actionB = jobId -> {};

        // Schedule and execute job-a
        scheduler.scheduleOneTime("job-a-completed", Instant.now().plus(1, ChronoUnit.SECONDS), actionA);

        // Add dependency
        scheduler.addDependency("job-a-completed", "job-b-dependent");

        // Wait for job-a to complete
        try {
            latch.await(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // Now job-b should be able to execute
        Awaitility.await()
            .atMost(Duration.ofSeconds(2))
            .until(() -> scheduler.canExecute("job-b-dependent"));
    }

    @Test
    void testMultipleDependencies() {
        scheduler.addDependency("job-a", "job-c");
        scheduler.addDependency("job-b", "job-c");

        Set<String> deps = scheduler.getDependencies("job-c");
        assertThat(deps).containsExactlyInAnyOrder("job-a", "job-b");
    }

    // ==================== JOB CONTROL TESTS ====================

    @Test
    void testPauseAndResumeJob() throws Exception {
        AtomicInteger executionCount = new AtomicInteger(0);

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionCount.incrementAndGet();
        };

        scheduler.scheduleInterval("pause-test", 1, action);

        // Wait for some executions
        Awaitility.await()
            .atMost(Duration.ofSeconds(3))
            .until(() -> executionCount.get() >= 1);

        int countBeforePause = executionCount.get();

        // Pause the job
        scheduler.pauseJob("pause-test");

        Optional<SyncScheduler.ScheduledJobInfo> pausedInfo = scheduler.getJobInfo("pause-test");
        assertThat(pausedInfo).isPresent();
        assertThat(pausedInfo.get().status()).isEqualTo(SyncScheduler.ScheduleStatus.PAUSED);

        // Wait and verify execution count doesn't increase
        Thread.sleep(2000);
        assertThat(executionCount.get()).isEqualTo(countBeforePause);

        // Resume the job
        scheduler.resumeJob("pause-test");

        Optional<SyncScheduler.ScheduledJobInfo> resumedInfo = scheduler.getJobInfo("pause-test");
        assertThat(resumedInfo).isPresent();
        assertThat(resumedInfo.get().status()).isEqualTo(SyncScheduler.ScheduleStatus.SCHEDULED);

        // Wait for more executions
        Awaitility.await()
            .atMost(Duration.ofSeconds(3))
            .until(() -> executionCount.get() > countBeforePause);
    }

    @Test
    void testUnscheduleJob() {
        AtomicInteger executionCount = new AtomicInteger(0);

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionCount.incrementAndGet();
        };

        scheduler.scheduleInterval("unschedule-test", 1, action);

        // Unschedule the job
        boolean unscheduled = scheduler.unscheduleJob("unschedule-test");
        assertThat(unscheduled).isTrue();

        // Job should no longer exist
        Optional<SyncScheduler.ScheduledJobInfo> jobInfo = scheduler.getJobInfo("unschedule-test");
        assertThat(jobInfo).isEmpty();
    }

    // ==================== JOB QUERY TESTS ====================

    @Test
    void testGetJobInfo() {
        SyncScheduler.ScheduledJobAction action = jobId -> {};

        scheduler.scheduleCron("info-test", "0/5 * * * * ?", action, "UTC");

        Optional<SyncScheduler.ScheduledJobInfo> jobInfo = scheduler.getJobInfo("info-test");

        assertThat(jobInfo).isPresent();
        assertThat(jobInfo.get().jobId()).isEqualTo("info-test");
        assertThat(jobInfo.get().scheduleExpression()).isEqualTo("0/5 * * * * ?");
    }

    @Test
    void testGetAllJobs() {
        SyncScheduler.ScheduledJobAction action = jobId -> {};

        scheduler.scheduleCron("job-1", "0/5 * * * * ?", action, "UTC");
        scheduler.scheduleInterval("job-2", 5, action);
        scheduler.scheduleOneTime("job-3", Instant.now().plus(10, ChronoUnit.SECONDS), action);

        List<SyncScheduler.ScheduledJobInfo> allJobs = scheduler.getAllJobs();
        assertThat(allJobs).hasSizeGreaterThanOrEqualTo(3);
    }

    @Test
    void testGetJobsByStatus() throws Exception {
        SyncScheduler.ScheduledJobAction action = jobId -> {};

        scheduler.scheduleCron("scheduled-1", "0/5 * * * * ?", action, "UTC");
        scheduler.scheduleCron("scheduled-2", "0/5 * * * * ?", action, "UTC");
        scheduler.scheduleCron("paused-1", "0/5 * * * * ?", action, "UTC");

        scheduler.pauseJob("paused-1");

        List<SyncScheduler.ScheduledJobInfo> scheduledJobs =
            scheduler.getJobsByStatus(SyncScheduler.ScheduleStatus.SCHEDULED);

        List<SyncScheduler.ScheduledJobInfo> pausedJobs =
            scheduler.getJobsByStatus(SyncScheduler.ScheduleStatus.PAUSED);

        assertThat(scheduledJobs).hasSizeGreaterThanOrEqualTo(2);
        assertThat(pausedJobs).hasSizeGreaterThanOrEqualTo(1);
    }

    @Test
    void testGetNextExecutionTime() {
        SyncScheduler.ScheduledJobAction action = jobId -> {};

        Instant executeAt = Instant.now().plus(5, ChronoUnit.SECONDS);
        scheduler.scheduleOneTime("next-exec-test", executeAt, action);

        Optional<Instant> nextExecution = scheduler.getNextExecutionTime("next-exec-test");
        assertThat(nextExecution).isPresent();
        assertThat(nextExecution.get()).isCloseTo(executeAt, Duration.ofSeconds(1).toMillis());
    }

    // ==================== STATISTICS TESTS ====================

    @Test
    void testGetStats() throws Exception {
        SyncScheduler.ScheduledJobAction action = jobId -> {};

        scheduler.scheduleCron("stats-1", "0/5 * * * * ?", action, "UTC");
        scheduler.scheduleInterval("stats-2", 5, action);

        SyncScheduler.SchedulerStats stats = scheduler.getStats();

        assertThat(stats.totalJobs()).isGreaterThanOrEqualTo(2);
        assertThat(stats.totalScheduled()).isGreaterThanOrEqualTo(2);
    }

    // ==================== PERFORMANCE TESTS ====================

    @Test
    void testSchedule1000Jobs() {
        SyncScheduler.ScheduledJobAction action = jobId -> {};

        long startTime = System.currentTimeMillis();

        for (int i = 0; i < 1000; i++) {
            scheduler.scheduleCron(
                "perf-job-" + i,
                "0 0 12 * * ?", // Daily at noon
                action,
                "UTC"
            );
        }

        long duration = System.currentTimeMillis() - startTime;
        System.out.println("Scheduled 1000 jobs in " + duration + "ms");

        List<SyncScheduler.ScheduledJobInfo> allJobs = scheduler.getAllJobs();
        assertThat(allJobs).hasSizeGreaterThanOrEqualTo(1000);
    }

    @Test
    void testTimingDrift() {
        ConcurrentHashMap<String, Long> executionTimes = new ConcurrentHashMap<>();
        CountDownLatch latch = new CountDownLatch(3);

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionTimes.put(jobId + "_" + System.currentTimeMillis(), System.currentTimeMillis());
            latch.countDown();
        };

        // Schedule job to run every second
        scheduler.scheduleInterval("drift-test", 1, action);

        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        assertThat(executionTimes).hasSizeGreaterThanOrEqualTo(3);

        // Check that executions are roughly 1 second apart
        List<Long> times = executionTimes.values().stream().sorted().toList();
        if (times.size() >= 2) {
            for (int i = 1; i < times.size(); i++) {
                long diff = times.get(i) - times.get(i - 1);
                long drift = Math.abs(diff - 1000);
                System.out.println("Execution interval: " + diff + "ms, drift: " + drift + "ms");
                assertThat(drift).isLessThan(1000); // Less than 1 second drift
            }
        }
    }

    @Test
    void testConcurrentScheduling() throws Exception {
        int threadCount = 10;
        int jobsPerThread = 100;
        CountDownLatch latch = new CountDownLatch(threadCount);

        SyncScheduler.ScheduledJobAction action = jobId -> {};

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            new Thread(() -> {
                try {
                    for (int i = 0; i < jobsPerThread; i++) {
                        scheduler.scheduleCron(
                            "concurrent-job-" + threadId + "-" + i,
                            "0 0 12 * * ?",
                            action,
                            "UTC"
                        );
                    }
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        assertThat(latch.await(30, TimeUnit.SECONDS)).isTrue();

        List<SyncScheduler.ScheduledJobInfo> allJobs = scheduler.getAllJobs();
        assertThat(allJobs).hasSizeGreaterThanOrEqualTo(threadCount * jobsPerThread);
    }

    // ==================== ERROR HANDLING TESTS ====================

    @Test
    void testJobExecutionError() {
        AtomicInteger executionCount = new AtomicInteger(0);

        SyncScheduler.ScheduledJobAction action = jobId -> {
            executionCount.incrementAndGet();
            throw new RuntimeException("Simulated error");
        };

        scheduler.scheduleOneTime(
            "error-test",
            Instant.now().plus(1, ChronoUnit.SECONDS),
            action
        );

        // Wait for execution
        Awaitility.await()
            .atMost(Duration.ofSeconds(3))
            .until(() -> executionCount.get() > 0);

        // Job should have executed despite error
        assertThat(executionCount.get()).isGreaterThan(0);
    }

    @Test
    void testInvalidCronExpression() {
        SyncScheduler.ScheduledJobAction action = jobId -> {};

        assertThatThrownBy(() -> scheduler.scheduleCron(
            "invalid-cron",
            "invalid cron expression",
            action,
            "UTC"
        )).isInstanceOf(SchedulerConfigException.class);
    }
}
