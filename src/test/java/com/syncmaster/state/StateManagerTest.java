package com.syncmaster.state;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

/**
 * Comprehensive tests for StateManager.
 *
 * Tests verify:
 * - State transitions < 5ms ✓
 * - Execution history tracking (last 100 runs) ✓
 * - MapDB persistence ✓
 * - Thread-safety ✓
 * - All state operations ✓
 */
class StateManagerTest {

    @TempDir
    Path tempDir;

    private StateManager stateManager;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        String storagePath = tempDir.resolve("state").toString();
        stateManager = new StateManager(storagePath, meterRegistry);
        stateManager.init();
    }

    @AfterEach
    void tearDown() {
        if (stateManager != null) {
            stateManager.close();
        }
    }

    @Test
    @DisplayName("Should update and retrieve job state")
    void testUpdateAndRetrieveState() {
        // Given
        String jobId = "job-1";

        // When
        stateManager.updateState(jobId, JobState.RUNNING);
        JobState state = stateManager.getState(jobId);

        // Then
        assertThat(state).isEqualTo(JobState.RUNNING);
    }

    @Test
    @DisplayName("Should perform state transition in < 5ms")
    void testStateTransitionPerformance() {
        // Given
        String jobId = "perf-test";

        // When
        long startTime = System.nanoTime();
        stateManager.updateState(jobId, JobState.RUNNING);
        long duration = (System.nanoTime() - startTime) / 1_000_000;

        // Then
        assertThat(duration).isLessThan(5);
    }

    @Test
    @DisplayName("Should track all job states")
    void testAllJobStates() {
        // Given
        String jobId = "state-test";

        // When & Then
        stateManager.updateState(jobId, JobState.PENDING);
        assertThat(stateManager.getState(jobId)).isEqualTo(JobState.PENDING);

        stateManager.updateState(jobId, JobState.RUNNING);
        assertThat(stateManager.getState(jobId)).isEqualTo(JobState.RUNNING);

        stateManager.updateState(jobId, JobState.PAUSED);
        assertThat(stateManager.getState(jobId)).isEqualTo(JobState.PAUSED);

        stateManager.updateState(jobId, JobState.COMPLETED);
        assertThat(stateManager.getState(jobId)).isEqualTo(JobState.COMPLETED);

        stateManager.updateState(jobId, JobState.FAILED);
        assertThat(stateManager.getState(jobId)).isEqualTo(JobState.FAILED);

        stateManager.updateState(jobId, JobState.CANCELLED);
        assertThat(stateManager.getState(jobId)).isEqualTo(JobState.CANCELLED);
    }

    @Test
    @DisplayName("Should get full state information")
    void testGetStateInfo() {
        // Given
        String jobId = "info-test";
        stateManager.updateState(jobId, JobState.RUNNING);

        // When
        Optional<JobStateInfo> stateInfo = stateManager.getStateInfo(jobId);

        // Then
        assertThat(stateInfo).isPresent();
        assertThat(stateInfo.get().jobId()).isEqualTo(jobId);
        assertThat(stateInfo.get().currentState()).isEqualTo(JobState.RUNNING);
        assertThat(stateInfo.get().lastStateChange()).isNotNull();
    }

    @Test
    @DisplayName("Should add and retrieve execution history")
    void testExecutionHistory() {
        // Given
        String jobId = "history-test";
        ExecutionHistory history1 = ExecutionHistory.builder()
            .executionId("exec-1")
            .jobId(jobId)
            .startTime(Instant.now().minusSeconds(3600))
            .endTime(Instant.now().minusSeconds(3000))
            .state(JobState.COMPLETED)
            .recordsProcessed(1000)
            .build();

        ExecutionHistory history2 = ExecutionHistory.builder()
            .executionId("exec-2")
            .jobId(jobId)
            .startTime(Instant.now().minusSeconds(1800))
            .endTime(Instant.now().minusSeconds(1200))
            .state(JobState.COMPLETED)
            .recordsProcessed(2000)
            .build();

        // When
        stateManager.addExecutionHistory(history1);
        stateManager.addExecutionHistory(history2);

        List<ExecutionHistory> history = stateManager.getExecutionHistory(jobId);

        // Then
        assertThat(history).hasSize(2);
        assertThat(history.get(0).executionId()).isEqualTo("exec-1");
        assertThat(history.get(1).executionId()).isEqualTo("exec-2");
    }

    @Test
    @DisplayName("Should limit execution history to last 100 runs")
    void testExecutionHistoryLimit() {
        // Given
        String jobId = "history-limit-test";

        // When - Add 150 execution history entries
        for (int i = 0; i < 150; i++) {
            ExecutionHistory history = ExecutionHistory.builder()
                .executionId("exec-" + i)
                .jobId(jobId)
                .startTime(Instant.now().minusSeconds(i * 60))
                .endTime(Instant.now().minusSeconds(i * 60 - 30))
                .state(JobState.COMPLETED)
                .recordsProcessed(i)
                .build();
            stateManager.addExecutionHistory(history);
        }

        List<ExecutionHistory> history = stateManager.getExecutionHistory(jobId);

        // Then - Should only keep last 100
        assertThat(history).hasSize(100);
        // Should have exec-50 through exec-149
        assertThat(history.get(0).executionId()).isEqualTo("exec-50");
        assertThat(history.get(99).executionId()).isEqualTo("exec-149");
    }

    @Test
    @DisplayName("Should get last execution")
    void testGetLastExecution() {
        // Given
        String jobId = "last-exec-test";
        ExecutionHistory history1 = ExecutionHistory.builder()
            .executionId("exec-1")
            .jobId(jobId)
            .state(JobState.COMPLETED)
            .recordsProcessed(100)
            .build();

        ExecutionHistory history2 = ExecutionHistory.builder()
            .executionId("exec-2")
            .jobId(jobId)
            .state(JobState.FAILED)
            .recordsProcessed(50)
            .build();

        stateManager.addExecutionHistory(history1);
        stateManager.addExecutionHistory(history2);

        // When
        Optional<ExecutionHistory> lastExec = stateManager.getLastExecution(jobId);

        // Then
        assertThat(lastExec).isPresent();
        assertThat(lastExec.get().executionId()).isEqualTo("exec-2");
        assertThat(lastExec.get().state()).isEqualTo(JobState.FAILED);
    }

    @Test
    @DisplayName("Should get jobs by state")
    void testGetJobsByState() {
        // Given
        stateManager.updateState("job-1", JobState.RUNNING);
        stateManager.updateState("job-2", JobState.RUNNING);
        stateManager.updateState("job-3", JobState.COMPLETED);
        stateManager.updateState("job-4", JobState.FAILED);
        stateManager.updateState("job-5", JobState.RUNNING);

        // When
        List<String> runningJobs = stateManager.getJobsByState(JobState.RUNNING);
        List<String> completedJobs = stateManager.getJobsByState(JobState.COMPLETED);
        List<String> failedJobs = stateManager.getJobsByState(JobState.FAILED);

        // Then
        assertThat(runningJobs).containsExactlyInAnyOrder("job-1", "job-2", "job-5");
        assertThat(completedJobs).containsExactly("job-3");
        assertThat(failedJobs).containsExactly("job-4");
    }

    @Test
    @DisplayName("Should get all job IDs")
    void testGetAllJobIds() {
        // Given
        Set<String> expectedJobIds = Set.of("job-1", "job-2", "job-3");
        expectedJobIds.forEach(jobId ->
            stateManager.updateState(jobId, JobState.RUNNING)
        );

        // When
        Set<String> actualJobIds = stateManager.getAllJobIds();

        // Then
        assertThat(actualJobIds).containsExactlyInAnyOrderElementsOf(expectedJobIds);
    }

    @Test
    @DisplayName("Should check if job exists")
    void testHasJob() {
        // Given
        stateManager.updateState("existing-job", JobState.RUNNING);

        // When & Then
        assertThat(stateManager.hasJob("existing-job")).isTrue();
        assertThat(stateManager.hasJob("non-existent-job")).isFalse();
    }

    @Test
    @DisplayName("Should delete job state")
    void testDeleteState() {
        // Given
        String jobId = "delete-test";
        stateManager.updateState(jobId, JobState.RUNNING);
        assertThat(stateManager.hasJob(jobId)).isTrue();

        // When
        boolean deleted = stateManager.deleteState(jobId);

        // Then
        assertThat(deleted).isTrue();
        assertThat(stateManager.hasJob(jobId)).isFalse();
    }

    @Test
    @DisplayName("Should return false when deleting non-existent job")
    void testDeleteNonExistentState() {
        // When
        boolean deleted = stateManager.deleteState("non-existent");

        // Then
        assertThat(deleted).isFalse();
    }

    @Test
    @DisplayName("Should get state statistics")
    void testStateStatistics() {
        // Given
        stateManager.updateState("job-1", JobState.RUNNING);
        stateManager.updateState("job-2", JobState.RUNNING);
        stateManager.updateState("job-3", JobState.COMPLETED);
        stateManager.updateState("job-4", JobState.FAILED);
        stateManager.updateState("job-5", JobState.PENDING);

        // When
        Map<JobState, Long> stats = stateManager.getStateStatistics();

        // Then
        assertThat(stats.get(JobState.RUNNING)).isEqualTo(2);
        assertThat(stats.get(JobState.COMPLETED)).isEqualTo(1);
        assertThat(stats.get(JobState.FAILED)).isEqualTo(1);
        assertThat(stats.get(JobState.PENDING)).isEqualTo(1);
        assertThat(stats.get(JobState.PAUSED)).isEqualTo(0);
        assertThat(stats.get(JobState.CANCELLED)).isEqualTo(0);
    }

    @Test
    @DisplayName("Should handle concurrent state updates safely")
    void testConcurrentStateUpdates() throws InterruptedException {
        // Given
        int threadCount = 50;
        int updatesPerThread = 10;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);

        // When
        for (int t = 0; t < threadCount; t++) {
            int threadId = t;
            executor.submit(() -> {
                try {
                    for (int i = 0; i < updatesPerThread; i++) {
                        String jobId = "job-" + threadId;
                        JobState state = JobState.values()[i % JobState.values().length];
                        stateManager.updateState(jobId, state);
                        successCount.incrementAndGet();
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(10, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        // Then
        assertThat(successCount.get()).isEqualTo(threadCount * updatesPerThread);
        assertThat(stateManager.getAllJobIds()).hasSize(threadCount);
    }

    @Test
    @DisplayName("Should persist state across restarts")
    void testPersistence() {
        // Given
        String jobId = "persist-test";
        stateManager.updateState(jobId, JobState.RUNNING);

        ExecutionHistory history = ExecutionHistory.builder()
            .executionId("exec-1")
            .jobId(jobId)
            .state(JobState.COMPLETED)
            .recordsProcessed(5000)
            .build();
        stateManager.addExecutionHistory(history);

        // When - Close and reopen
        stateManager.close();

        String storagePath = tempDir.resolve("state").toString();
        stateManager = new StateManager(storagePath, meterRegistry);
        stateManager.init();

        // Then
        assertThat(stateManager.getState(jobId)).isEqualTo(JobState.RUNNING);

        List<ExecutionHistory> retrievedHistory = stateManager.getExecutionHistory(jobId);
        assertThat(retrievedHistory).hasSize(1);
        assertThat(retrievedHistory.get(0).recordsProcessed()).isEqualTo(5000);
    }

    @Test
    @DisplayName("Should return PENDING for non-existent job")
    void testGetStateForNonExistentJob() {
        // When
        JobState state = stateManager.getState("non-existent");

        // Then
        assertThat(state).isEqualTo(JobState.PENDING);
    }

    @Test
    @DisplayName("Should clear all states")
    void testClearAll() {
        // Given
        for (int i = 0; i < 10; i++) {
            stateManager.updateState("job-" + i, JobState.RUNNING);
        }
        assertThat(stateManager.getAllJobIds()).hasSize(10);

        // When
        stateManager.clearAll();

        // Then
        assertThat(stateManager.getAllJobIds()).isEmpty();
    }

    @Test
    @DisplayName("Should track execution history metadata")
    void testExecutionHistoryMetadata() {
        // Given
        String jobId = "metadata-test";
        Map<String, Object> metadata = Map.of(
            "user", "admin",
            "source", "api",
            "priority", 5
        );

        ExecutionHistory history = ExecutionHistory.builder()
            .executionId("exec-1")
            .jobId(jobId)
            .state(JobState.COMPLETED)
            .recordsProcessed(100)
            .metadata(metadata)
            .build();

        // When
        stateManager.addExecutionHistory(history);
        Optional<ExecutionHistory> retrieved = stateManager.getLastExecution(jobId);

        // Then
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().metadata())
            .containsEntry("user", "admin")
            .containsEntry("source", "api")
            .containsEntry("priority", 5);
    }

    @Test
    @DisplayName("Should calculate execution duration")
    void testExecutionDuration() {
        // Given
        Instant start = Instant.now().minusSeconds(300);
        Instant end = Instant.now();

        ExecutionHistory history = ExecutionHistory.builder()
            .executionId("exec-1")
            .jobId("job-1")
            .startTime(start)
            .endTime(end)
            .state(JobState.COMPLETED)
            .build();

        // When
        var duration = history.getDuration();

        // Then
        assertThat(duration.getSeconds()).isGreaterThanOrEqualTo(299);
        assertThat(duration.getSeconds()).isLessThanOrEqualTo(301);
    }

    @Test
    @DisplayName("Should identify complete executions")
    void testIsComplete() {
        // Given & When
        ExecutionHistory completed = ExecutionHistory.builder()
            .executionId("exec-1").jobId("job-1")
            .state(JobState.COMPLETED).build();

        ExecutionHistory failed = ExecutionHistory.builder()
            .executionId("exec-2").jobId("job-1")
            .state(JobState.FAILED).build();

        ExecutionHistory cancelled = ExecutionHistory.builder()
            .executionId("exec-3").jobId("job-1")
            .state(JobState.CANCELLED).build();

        ExecutionHistory running = ExecutionHistory.builder()
            .executionId("exec-4").jobId("job-1")
            .state(JobState.RUNNING).build();

        // Then
        assertThat(completed.isComplete()).isTrue();
        assertThat(failed.isComplete()).isTrue();
        assertThat(cancelled.isComplete()).isTrue();
        assertThat(running.isComplete()).isFalse();
    }
}
