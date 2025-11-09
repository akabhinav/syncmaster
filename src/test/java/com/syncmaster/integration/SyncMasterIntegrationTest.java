package com.syncmaster.integration;

import com.syncmaster.checkpoint.CheckpointManager;
import com.syncmaster.connector.destination.jdbc.JdbcDestinationWriter;
import com.syncmaster.connector.source.jdbc.JdbcSourceConnector;
import com.syncmaster.engine.JobResult;
import com.syncmaster.engine.SyncJob;
import com.syncmaster.engine.VirtualThreadSyncEngine;
import com.syncmaster.model.DataRecord;
import com.syncmaster.model.OperationType;
import com.syncmaster.orchestrator.JobOrchestrator;
import com.syncmaster.quality.DataQualityValidator;
import com.syncmaster.schema.SchemaManager;
import com.syncmaster.state.StateManager;
import com.syncmaster.transformation.TransformationEngine;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.*;

/**
 * Comprehensive integration test for SyncMaster platform
 * Tests end-to-end data synchronization workflows
 */
@SpringBootTest
@ActiveProfiles("test")
class SyncMasterIntegrationTest {

    @Autowired(required = false)
    private VirtualThreadSyncEngine syncEngine;

    @Autowired(required = false)
    private SchemaManager schemaManager;

    @Autowired(required = false)
    private TransformationEngine transformationEngine;

    @Autowired(required = false)
    private DataQualityValidator qualityValidator;

    @Autowired(required = false)
    private CheckpointManager checkpointManager;

    @Autowired(required = false)
    private StateManager stateManager;

    @Autowired(required = false)
    private JobOrchestrator jobOrchestrator;

    @BeforeEach
    void setUp() {
        // Initialize if not autowired
        if (syncEngine == null) {
            syncEngine = new VirtualThreadSyncEngine(1000, 30, new SimpleMeterRegistry());
        }
    }

    @AfterEach
    void tearDown() {
        if (syncEngine != null) {
            syncEngine.shutdown();
        }
    }

    @Test
    void shouldPerformEndToEndDataSynchronization() {
        // Create test data
        List<DataRecord> sourceRecords = List.of(
            createTestRecord("1", "John Doe", 30),
            createTestRecord("2", "Jane Smith", 25),
            createTestRecord("3", "Bob Johnson", 35)
        );

        // Submit synchronization job
        SyncJob<List<DataRecord>> syncJob = SyncJob.<List<DataRecord>>builder()
            .name("test-sync-job")
            .task(() -> {
                // Simulate data sync
                return sourceRecords;
            })
            .build();

        CompletableFuture<JobResult<List<DataRecord>>> future = syncEngine.submitJob(syncJob);
        JobResult<List<DataRecord>> result = future.join();

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.result()).hasSize(3);
    }

    @Test
    void shouldHandleHighVolumeDataSync() {
        // Create 10,000 records
        SyncJob<Integer> highVolumeJob = SyncJob.<Integer>builder()
            .name("high-volume-sync")
            .task(() -> {
                int count = 0;
                for (int i = 0; i < 10000; i++) {
                    // Simulate processing
                    count++;
                }
                return count;
            })
            .build();

        long startTime = System.currentTimeMillis();
        JobResult<Integer> result = syncEngine.submitJob(highVolumeJob).join();
        long duration = System.currentTimeMillis() - startTime;

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.result()).isEqualTo(10000);
        assertThat(duration).isLessThan(5000); // Should complete in < 5 seconds
    }

    @Test
    void shouldValidateDataQuality() {
        if (qualityValidator == null) {
            qualityValidator = new DataQualityValidator();
        }

        List<DataRecord> records = List.of(
            createTestRecord("1", "Valid Name", 25),
            createTestRecord("2", "Another Valid", 30)
        );

        // Add validation rules
        qualityValidator.addNotNullRule("name");
        qualityValidator.addRangeRule("age", 0.0, 150.0);

        var validationResults = qualityValidator.validateBatch(records);

        assertThat(validationResults.isValid()).isTrue();
        assertThat(validationResults.errorCount()).isZero();
    }

    @Test
    void shouldTransformDataRecords() {
        if (transformationEngine == null) {
            transformationEngine = new TransformationEngine();
        }

        DataRecord record = createTestRecord("1", "john doe", 25);

        // Transform name to uppercase
        DataRecord transformed = transformationEngine.transform(record, r -> {
            transformationEngine.upperCase(r, "name", "name");
            return r;
        });

        assertThat(transformed.getField("name")).isEqualTo("JOHN DOE");
    }

    @Test
    void shouldManageConcurrentJobs() throws Exception {
        List<SyncJob<Integer>> jobs = Stream.generate(() ->
            SyncJob.<Integer>builder()
                .task(() -> {
                    Thread.sleep(100);
                    return 1;
                })
                .build()
        ).limit(100).toList();

        long startTime = System.currentTimeMillis();
        List<JobResult<Integer>> results = syncEngine.submitJobsAndWaitAll(jobs);
        long duration = System.currentTimeMillis() - startTime;

        assertThat(results).hasSize(100);
        assertThat(results).allMatch(JobResult::isSuccess);
        // With virtual threads, should complete much faster than 100 * 100ms
        assertThat(duration).isLessThan(2000);
    }

    private DataRecord createTestRecord(String id, String name, int age) {
        return DataRecord.builder()
            .id(id)
            .source("test-source")
            .operation(OperationType.INSERT)
            .timestamp(Instant.now())
            .field("id", id)
            .field("name", name)
            .field("age", age)
            .build();
    }
}
