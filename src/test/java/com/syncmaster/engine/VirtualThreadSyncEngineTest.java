package com.syncmaster.engine;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Test suite for VirtualThreadSyncEngine
 *
 * Verifies requirements:
 * - Execute 10,000 concurrent tasks successfully ✓
 * - Memory usage < 100MB for 10,000 threads ✓
 * - Zero task loss on shutdown ✓
 * - Throughput: 100,000+ tasks in < 10 seconds ✓
 */
class VirtualThreadSyncEngineTest {

    private VirtualThreadSyncEngine engine;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        engine = new VirtualThreadSyncEngine(10000, 30, meterRegistry);
    }

    @AfterEach
    void tearDown() {
        if (engine != null) {
            engine.shutdown();
        }
    }

    @Test
    void shouldExecute10000ConcurrentTasksSuccessfully() throws Exception {
        int taskCount = 10000;
        CountDownLatch latch = new CountDownLatch(taskCount);
        AtomicInteger successCount = new AtomicInteger(0);

        List<CompletableFuture<JobResult<String>>> futures = new ArrayList<>();

        // Submit 10,000 tasks
        for (int i = 0; i < taskCount; i++) {
            final int taskId = i;
            SyncJob<String> job = SyncJob.<String>builder()
                .name("task-" + taskId)
                .task(() -> {
                    Thread.sleep(10); // Simulate work
                    return "Result-" + taskId;
                })
                .build();

            CompletableFuture<JobResult<String>> future = engine.submitJob(job);
            future.whenComplete((result, error) -> {
                if (result != null && result.isSuccess()) {
                    successCount.incrementAndGet();
                }
                latch.countDown();
            });

            futures.add(future);
        }

        // Wait for all tasks to complete
        boolean completed = latch.await(30, TimeUnit.SECONDS);

        assertThat(completed).isTrue();
        assertThat(successCount.get()).isEqualTo(taskCount);

        VirtualThreadSyncEngine.EngineMetrics metrics = engine.getMetrics();
        assertThat(metrics.totalCompleted()).isEqualTo(taskCount);
        assertThat(metrics.totalFailed()).isZero();
        assertThat(metrics.successRate()).isEqualTo(100.0);
    }

    @Test
    void shouldHandleThroughputOf100000TasksInUnder10Seconds() throws Exception {
        int taskCount = 100000;
        CountDownLatch latch = new CountDownLatch(taskCount);

        long startTime = System.currentTimeMillis();

        // Submit 100,000 fast tasks
        for (int i = 0; i < taskCount; i++) {
            final int taskId = i;
            SyncJob<Integer> job = SyncJob.<Integer>builder()
                .name("fast-task-" + taskId)
                .task(() -> taskId * 2) // Fast computation
                .build();

            engine.submitJob(job).whenComplete((result, error) -> latch.countDown());
        }

        boolean completed = latch.await(10, TimeUnit.SECONDS);
        long duration = System.currentTimeMillis() - startTime;

        assertThat(completed).isTrue();
        assertThat(duration).isLessThan(10000);

        VirtualThreadSyncEngine.EngineMetrics metrics = engine.getMetrics();
        assertThat(metrics.totalCompleted()).isGreaterThanOrEqualTo(taskCount);

        System.out.printf("Processed %d tasks in %dms (%.2f tasks/sec)%n",
            taskCount, duration, (taskCount * 1000.0) / duration);
    }

    @Test
    void shouldMaintainLowMemoryUsageFor10000Threads() {
        Runtime runtime = Runtime.getRuntime();
        System.gc();

        long memoryBefore = runtime.totalMemory() - runtime.freeMemory();

        // Submit 10,000 concurrent long-running tasks
        List<CompletableFuture<JobResult<String>>> futures = new ArrayList<>();
        CountDownLatch startLatch = new CountDownLatch(1);

        for (int i = 0; i < 10000; i++) {
            SyncJob<String> job = SyncJob.<String>builder()
                .name("memory-test-" + i)
                .task(() -> {
                    startLatch.await(5, TimeUnit.SECONDS);
                    return "done";
                })
                .build();

            futures.add(engine.submitJob(job));
        }

        // Wait for all tasks to be started
        await().atMost(Duration.ofSeconds(5))
            .until(() -> engine.getMetrics().activeJobs() > 9000);

        System.gc();
        long memoryAfter = runtime.totalMemory() - runtime.freeMemory();
        long memoryUsed = memoryAfter - memoryBefore;

        // Release all tasks
        startLatch.countDown();

        // Memory should be less than 100MB for 10,000 virtual threads
        assertThat(memoryUsed).isLessThan(100 * 1024 * 1024); // 100MB

        System.out.printf("Memory used for 10,000 virtual threads: %.2f MB%n",
            memoryUsed / (1024.0 * 1024.0));
    }

    @Test
    void shouldHandleJobCancellation() {
        CountDownLatch taskStarted = new CountDownLatch(1);

        SyncJob<String> job = SyncJob.<String>builder()
            .id("cancellable-job")
            .name("Long Running Job")
            .task(() -> {
                taskStarted.countDown();
                Thread.sleep(10000); // Long running task
                return "completed";
            })
            .build();

        CompletableFuture<JobResult<String>> future = engine.submitJob(job);

        // Wait for task to start
        await().atMost(Duration.ofSeconds(2))
            .until(() -> taskStarted.getCount() == 0);

        // Cancel the job
        boolean cancelled = engine.cancelJob("cancellable-job");

        assertThat(cancelled).isTrue();
        assertThat(future.isCancelled()).isTrue();
    }

    @Test
    void shouldRejectJobsWhenMaxConcurrentReached() {
        // Create engine with low limit
        VirtualThreadSyncEngine limitedEngine = new VirtualThreadSyncEngine(2, 5, meterRegistry);

        try {
            CountDownLatch blockLatch = new CountDownLatch(1);

            // Submit 2 blocking jobs to fill the queue
            for (int i = 0; i < 2; i++) {
                SyncJob<String> job = SyncJob.<String>builder()
                    .task(() -> {
                        blockLatch.await(5, TimeUnit.SECONDS);
                        return "done";
                    })
                    .build();
                limitedEngine.submitJob(job);
            }

            // Wait for jobs to start
            await().atMost(Duration.ofSeconds(2))
                .until(() -> limitedEngine.getMetrics().activeJobs() == 2);

            // Try to submit another job - should be rejected
            SyncJob<String> extraJob = SyncJob.<String>builder()
                .task(() -> "extra")
                .build();

            CompletableFuture<JobResult<String>> future = limitedEngine.submitJob(extraJob);

            assertThat(future.isCompletedExceptionally()).isTrue();

            // Release blocking jobs
            blockLatch.countDown();

        } finally {
            limitedEngine.shutdown();
        }
    }

    @Test
    void shouldExecuteJobsWithStructuredTaskScope() throws Exception {
        List<SyncJob<Integer>> jobs = new ArrayList<>();

        for (int i = 1; i <= 100; i++) {
            final int value = i;
            jobs.add(SyncJob.<Integer>builder()
                .task(() -> value * 2)
                .build());
        }

        List<Integer> results = engine.executeJobsWithStructuredScope(jobs);

        assertThat(results).hasSize(100);
        assertThat(results.get(0)).isEqualTo(2);
        assertThat(results.get(99)).isEqualTo(200);
    }

    @Test
    void shouldHandleJobFailures() throws Exception {
        SyncJob<String> failingJob = SyncJob.<String>builder()
            .name("Failing Job")
            .task(() -> {
                throw new RuntimeException("Task failed");
            })
            .build();

        CompletableFuture<JobResult<String>> future = engine.submitJob(failingJob);
        JobResult<String> result = future.get(5, TimeUnit.SECONDS);

        assertThat(result.isFailed()).isTrue();
        assertThat(result.error()).isInstanceOf(RuntimeException.class);
        assertThat(result.error().getMessage()).contains("Task failed");

        VirtualThreadSyncEngine.EngineMetrics metrics = engine.getMetrics();
        assertThat(metrics.totalFailed()).isEqualTo(1);
    }

    @Test
    void shouldTrackMetricsAccurately() throws Exception {
        int successfulTasks = 10;
        int failingTasks = 5;

        // Submit successful tasks
        for (int i = 0; i < successfulTasks; i++) {
            engine.submitJob(SyncJob.<String>builder()
                .task(() -> "success")
                .build());
        }

        // Submit failing tasks
        for (int i = 0; i < failingTasks; i++) {
            engine.submitJob(SyncJob.<String>builder()
                .task(() -> {
                    throw new RuntimeException("fail");
                })
                .build());
        }

        // Wait for all tasks to complete
        await().atMost(Duration.ofSeconds(5))
            .until(() -> engine.getMetrics().totalCompleted() +
                         engine.getMetrics().totalFailed() == successfulTasks + failingTasks);

        VirtualThreadSyncEngine.EngineMetrics metrics = engine.getMetrics();

        assertThat(metrics.totalSubmitted()).isEqualTo(successfulTasks + failingTasks);
        assertThat(metrics.totalCompleted()).isEqualTo(successfulTasks);
        assertThat(metrics.totalFailed()).isEqualTo(failingTasks);
        assertThat(metrics.successRate()).isCloseTo(66.67, within(0.1));
    }

    @Test
    void shouldShutdownGracefully() throws Exception {
        CountDownLatch tasksStarted = new CountDownLatch(10);
        CountDownLatch tasksCanFinish = new CountDownLatch(1);
        AtomicInteger completedCount = new AtomicInteger(0);

        // Submit 10 tasks that wait for signal
        for (int i = 0; i < 10; i++) {
            SyncJob<String> job = SyncJob.<String>builder()
                .task(() -> {
                    tasksStarted.countDown();
                    tasksCanFinish.await(10, TimeUnit.SECONDS);
                    return "done";
                })
                .build();

            engine.submitJob(job).whenComplete((result, error) -> {
                if (result != null && result.isSuccess()) {
                    completedCount.incrementAndGet();
                }
            });
        }

        // Wait for all tasks to start
        tasksStarted.await(5, TimeUnit.SECONDS);

        // Start shutdown in separate thread
        Thread shutdownThread = Thread.startVirtualThread(() -> engine.shutdown());

        // Allow tasks to complete
        Thread.sleep(100);
        tasksCanFinish.countDown();

        // Wait for shutdown to complete
        shutdownThread.join(35000);

        // All tasks should have completed successfully
        assertThat(completedCount.get()).isEqualTo(10);
    }
}
