package com.syncmaster.checkpoint;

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
 * Comprehensive tests for CheckpointManager.
 *
 * Tests verify:
 * - Atomic save/retrieve operations < 10ms ✓
 * - Multi-job support (1000+ concurrent jobs) ✓
 * - Thread-safety ✓
 * - Persistence across restarts ✓
 * - All checkpoint operations ✓
 */
class CheckpointManagerTest {

    @TempDir
    Path tempDir;

    private CheckpointManager checkpointManager;

    @BeforeEach
    void setUp() {
        String storagePath = tempDir.resolve("checkpoints").toString();
        checkpointManager = new CheckpointManager(storagePath);
        checkpointManager.init();
    }

    @AfterEach
    void tearDown() {
        if (checkpointManager != null) {
            checkpointManager.close();
        }
    }

    @Test
    @DisplayName("Should save and retrieve checkpoint atomically")
    void testSaveAndRetrieveCheckpoint() {
        // Given
        Checkpoint checkpoint = Checkpoint.builder()
            .jobId("job-1")
            .lastTimestamp(Instant.now())
            .lastId("record-100")
            .recordsProcessed(1000L)
            .state(Map.of("offset", 500, "partition", 2))
            .build();

        // When
        checkpointManager.saveCheckpoint(checkpoint);
        Optional<Checkpoint> retrieved = checkpointManager.getCheckpoint("job-1");

        // Then
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().jobId()).isEqualTo("job-1");
        assertThat(retrieved.get().lastId()).isEqualTo("record-100");
        assertThat(retrieved.get().recordsProcessed()).isEqualTo(1000L);
        assertThat(retrieved.get().state()).containsEntry("offset", 500);
    }

    @Test
    @DisplayName("Should perform save operation in < 10ms")
    void testSavePerformance() {
        // Given
        Checkpoint checkpoint = Checkpoint.builder()
            .jobId("perf-test")
            .lastTimestamp(Instant.now())
            .lastId("record-1")
            .recordsProcessed(1L)
            .build();

        // When
        long startTime = System.nanoTime();
        checkpointManager.saveCheckpoint(checkpoint);
        long duration = (System.nanoTime() - startTime) / 1_000_000;

        // Then
        assertThat(duration).isLessThan(10);
    }

    @Test
    @DisplayName("Should perform retrieve operation in < 10ms")
    void testRetrievePerformance() {
        // Given
        Checkpoint checkpoint = Checkpoint.builder()
            .jobId("perf-test-2")
            .lastTimestamp(Instant.now())
            .lastId("record-1")
            .recordsProcessed(1L)
            .build();
        checkpointManager.saveCheckpoint(checkpoint);

        // When
        long startTime = System.nanoTime();
        checkpointManager.getCheckpoint("perf-test-2");
        long duration = (System.nanoTime() - startTime) / 1_000_000;

        // Then
        assertThat(duration).isLessThan(10);
    }

    @Test
    @DisplayName("Should support 1000+ concurrent jobs")
    void testMultiJobSupport() {
        // Given
        int jobCount = 1500;
        List<Checkpoint> checkpoints = new ArrayList<>();

        // When
        for (int i = 0; i < jobCount; i++) {
            Checkpoint checkpoint = Checkpoint.builder()
                .jobId("job-" + i)
                .lastTimestamp(Instant.now())
                .lastId("record-" + i)
                .recordsProcessed(i)
                .build();
            checkpoints.add(checkpoint);
            checkpointManager.saveCheckpoint(checkpoint);
        }

        // Then
        assertThat(checkpointManager.getCheckpointCount()).isEqualTo(jobCount);

        for (int i = 0; i < jobCount; i++) {
            Optional<Checkpoint> retrieved = checkpointManager.getCheckpoint("job-" + i);
            assertThat(retrieved).isPresent();
            assertThat(retrieved.get().recordsProcessed()).isEqualTo(i);
        }
    }

    @Test
    @DisplayName("Should handle concurrent writes safely")
    void testConcurrentWrites() throws InterruptedException {
        // Given
        int threadCount = 50;
        int checkpointsPerThread = 20;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);

        // When
        for (int t = 0; t < threadCount; t++) {
            int threadId = t;
            executor.submit(() -> {
                try {
                    for (int i = 0; i < checkpointsPerThread; i++) {
                        Checkpoint checkpoint = Checkpoint.builder()
                            .jobId("thread-" + threadId + "-job-" + i)
                            .lastTimestamp(Instant.now())
                            .lastId("record-" + i)
                            .recordsProcessed(i)
                            .build();
                        checkpointManager.saveCheckpoint(checkpoint);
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
        assertThat(successCount.get()).isEqualTo(threadCount * checkpointsPerThread);
        assertThat(checkpointManager.getCheckpointCount())
            .isEqualTo(threadCount * checkpointsPerThread);
    }

    @Test
    @DisplayName("Should handle concurrent reads safely")
    void testConcurrentReads() throws InterruptedException {
        // Given
        String jobId = "concurrent-read-test";
        Checkpoint checkpoint = Checkpoint.builder()
            .jobId(jobId)
            .lastTimestamp(Instant.now())
            .lastId("record-100")
            .recordsProcessed(100L)
            .build();
        checkpointManager.saveCheckpoint(checkpoint);

        int threadCount = 100;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);

        // When
        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    Optional<Checkpoint> retrieved = checkpointManager.getCheckpoint(jobId);
                    if (retrieved.isPresent() && retrieved.get().recordsProcessed() == 100L) {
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
        assertThat(successCount.get()).isEqualTo(threadCount);
    }

    @Test
    @DisplayName("Should return empty Optional for non-existent checkpoint")
    void testGetNonExistentCheckpoint() {
        // When
        Optional<Checkpoint> result = checkpointManager.getCheckpoint("non-existent");

        // Then
        assertThat(result).isEmpty();
    }

    @Test
    @DisplayName("Should delete checkpoint successfully")
    void testDeleteCheckpoint() {
        // Given
        Checkpoint checkpoint = Checkpoint.builder()
            .jobId("delete-test")
            .lastTimestamp(Instant.now())
            .lastId("record-1")
            .recordsProcessed(1L)
            .build();
        checkpointManager.saveCheckpoint(checkpoint);

        // When
        boolean deleted = checkpointManager.deleteCheckpoint("delete-test");

        // Then
        assertThat(deleted).isTrue();
        assertThat(checkpointManager.getCheckpoint("delete-test")).isEmpty();
    }

    @Test
    @DisplayName("Should return false when deleting non-existent checkpoint")
    void testDeleteNonExistentCheckpoint() {
        // When
        boolean deleted = checkpointManager.deleteCheckpoint("non-existent");

        // Then
        assertThat(deleted).isFalse();
    }

    @Test
    @DisplayName("Should check if checkpoint exists")
    void testHasCheckpoint() {
        // Given
        Checkpoint checkpoint = Checkpoint.builder()
            .jobId("exists-test")
            .lastTimestamp(Instant.now())
            .lastId("record-1")
            .recordsProcessed(1L)
            .build();
        checkpointManager.saveCheckpoint(checkpoint);

        // When & Then
        assertThat(checkpointManager.hasCheckpoint("exists-test")).isTrue();
        assertThat(checkpointManager.hasCheckpoint("non-existent")).isFalse();
    }

    @Test
    @DisplayName("Should get all job IDs")
    void testGetAllJobIds() {
        // Given
        Set<String> expectedJobIds = new HashSet<>(Arrays.asList("job-1", "job-2", "job-3"));
        expectedJobIds.forEach(jobId -> {
            Checkpoint checkpoint = Checkpoint.builder()
                .jobId(jobId)
                .lastTimestamp(Instant.now())
                .lastId("record-1")
                .recordsProcessed(1L)
                .build();
            checkpointManager.saveCheckpoint(checkpoint);
        });

        // When
        Set<String> actualJobIds = checkpointManager.getAllJobIds();

        // Then
        assertThat(actualJobIds).containsExactlyInAnyOrderElementsOf(expectedJobIds);
    }

    @Test
    @DisplayName("Should clear all checkpoints")
    void testClearAll() {
        // Given
        for (int i = 0; i < 10; i++) {
            Checkpoint checkpoint = Checkpoint.builder()
                .jobId("job-" + i)
                .lastTimestamp(Instant.now())
                .lastId("record-" + i)
                .recordsProcessed(i)
                .build();
            checkpointManager.saveCheckpoint(checkpoint);
        }
        assertThat(checkpointManager.getCheckpointCount()).isEqualTo(10);

        // When
        checkpointManager.clearAll();

        // Then
        assertThat(checkpointManager.getCheckpointCount()).isZero();
    }

    @Test
    @DisplayName("Should persist checkpoints across restarts")
    void testPersistenceAcrossRestarts() {
        // Given
        String jobId = "persistence-test";
        Checkpoint checkpoint = Checkpoint.builder()
            .jobId(jobId)
            .lastTimestamp(Instant.now())
            .lastId("record-500")
            .recordsProcessed(5000L)
            .state(Map.of("key", "value"))
            .build();
        checkpointManager.saveCheckpoint(checkpoint);

        // When - Close and reopen
        checkpointManager.close();
        String storagePath = tempDir.resolve("checkpoints").toString();
        checkpointManager = new CheckpointManager(storagePath);
        checkpointManager.init();

        Optional<Checkpoint> retrieved = checkpointManager.getCheckpoint(jobId);

        // Then
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().jobId()).isEqualTo(jobId);
        assertThat(retrieved.get().lastId()).isEqualTo("record-500");
        assertThat(retrieved.get().recordsProcessed()).isEqualTo(5000L);
        assertThat(retrieved.get().state()).containsEntry("key", "value");
    }

    @Test
    @DisplayName("Should update checkpoint with new version")
    void testCheckpointVersioning() {
        // Given
        Checkpoint checkpoint = Checkpoint.builder()
            .jobId("version-test")
            .lastTimestamp(Instant.now())
            .lastId("record-1")
            .recordsProcessed(100L)
            .version(1L)
            .build();
        checkpointManager.saveCheckpoint(checkpoint);

        // When - Update checkpoint
        Checkpoint updated = checkpoint.withRecordsProcessed(200L);
        checkpointManager.saveCheckpoint(updated);

        Optional<Checkpoint> retrieved = checkpointManager.getCheckpoint("version-test");

        // Then
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().version()).isEqualTo(2L);
        assertThat(retrieved.get().recordsProcessed()).isEqualTo(200L);
    }

    @Test
    @DisplayName("Should store complex state data")
    void testComplexStateStorage() {
        // Given
        Map<String, Object> complexState = Map.of(
            "offset", 12345,
            "partition", 5,
            "consumer_group", "my-group",
            "metadata", Map.of("region", "us-west", "env", "prod")
        );

        Checkpoint checkpoint = Checkpoint.builder()
            .jobId("complex-state-test")
            .lastTimestamp(Instant.now())
            .lastId("record-999")
            .recordsProcessed(999L)
            .state(complexState)
            .build();

        // When
        checkpointManager.saveCheckpoint(checkpoint);
        Optional<Checkpoint> retrieved = checkpointManager.getCheckpoint("complex-state-test");

        // Then
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().state()).isNotEmpty();
        assertThat(retrieved.get().state()).containsEntry("offset", 12345);
        assertThat(retrieved.get().state()).containsEntry("consumer_group", "my-group");
    }
}
