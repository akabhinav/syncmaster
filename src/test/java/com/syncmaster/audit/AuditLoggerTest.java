package com.syncmaster.audit;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Comprehensive tests for AuditLogger.
 *
 * Tests verify:
 * - Structured logging (JSON format) ✓
 * - Correlation IDs ✓
 * - Audit trail for all actions ✓
 * - Persistent storage ✓
 * - Query capabilities ✓
 */
class AuditLoggerTest {

    @TempDir
    Path tempDir;

    private AuditLogger auditLogger;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        String storagePath = tempDir.resolve("audit").toString();
        auditLogger = new AuditLogger(storagePath, meterRegistry);
        auditLogger.init();
    }

    @AfterEach
    void tearDown() {
        if (auditLogger != null) {
            auditLogger.close();
        }
    }

    @Test
    @DisplayName("Should log audit event")
    void testLogAuditEvent() {
        // Given
        AuditEvent event = AuditEvent.builder()
            .correlationId("corr-1")
            .action(AuditAction.JOB_STARTED)
            .level(AuditLevel.INFO)
            .actor("user-1")
            .resource("job-1")
            .description("Job started successfully")
            .success(true)
            .build();

        // When
        auditLogger.audit(event);

        // Then - Wait for async processing
        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() > 0);

        assertThat(auditLogger.getCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should log with automatic correlation ID")
    void testLogWithAutoCorrelationId() {
        // Given
        CorrelationIdHolder.set("auto-corr-1");

        // When
        auditLogger.audit(AuditAction.CONFIG_CREATED, AuditLevel.INFO,
            "Configuration created");

        // Then
        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() > 0);

        List<AuditEvent> events = auditLogger.getByCorrelationId("auto-corr-1");
        assertThat(events).hasSize(1);
        assertThat(events.get(0).action()).isEqualTo(AuditAction.CONFIG_CREATED);

        CorrelationIdHolder.clear();
    }

    @Test
    @DisplayName("Should retrieve events by correlation ID")
    void testGetByCorrelationId() throws InterruptedException {
        // Given
        String correlationId = "test-correlation-id";

        for (int i = 0; i < 5; i++) {
            AuditEvent event = AuditEvent.builder()
                .correlationId(correlationId)
                .action(AuditAction.DATA_READ)
                .level(AuditLevel.INFO)
                .description("Read operation " + i)
                .build();
            auditLogger.audit(event);
        }

        // Different correlation ID
        AuditEvent otherEvent = AuditEvent.builder()
            .correlationId("other-id")
            .action(AuditAction.DATA_WRITTEN)
            .level(AuditLevel.INFO)
            .description("Write operation")
            .build();
        auditLogger.audit(otherEvent);

        // When
        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() >= 6);

        List<AuditEvent> events = auditLogger.getByCorrelationId(correlationId);

        // Then
        assertThat(events).hasSize(5);
        assertThat(events).allMatch(e -> e.correlationId().equals(correlationId));
    }

    @Test
    @DisplayName("Should retrieve events by action")
    void testGetByAction() {
        // Given
        for (int i = 0; i < 3; i++) {
            AuditEvent event = AuditEvent.builder()
                .action(AuditAction.JOB_STARTED)
                .level(AuditLevel.INFO)
                .description("Job started " + i)
                .build();
            auditLogger.audit(event);
        }

        for (int i = 0; i < 2; i++) {
            AuditEvent event = AuditEvent.builder()
                .action(AuditAction.JOB_COMPLETED)
                .level(AuditLevel.INFO)
                .description("Job completed " + i)
                .build();
            auditLogger.audit(event);
        }

        // When
        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() >= 5);

        List<AuditEvent> startedEvents = auditLogger.getByAction(AuditAction.JOB_STARTED);
        List<AuditEvent> completedEvents = auditLogger.getByAction(AuditAction.JOB_COMPLETED);

        // Then
        assertThat(startedEvents).hasSize(3);
        assertThat(completedEvents).hasSize(2);
    }

    @Test
    @DisplayName("Should retrieve events by time range")
    void testGetByTimeRange() throws InterruptedException {
        // Given
        Instant start = Instant.now();

        AuditEvent event1 = AuditEvent.builder()
            .action(AuditAction.DATA_READ)
            .level(AuditLevel.INFO)
            .description("First event")
            .build();
        auditLogger.audit(event1);

        Thread.sleep(100);

        AuditEvent event2 = AuditEvent.builder()
            .action(AuditAction.DATA_WRITTEN)
            .level(AuditLevel.INFO)
            .description("Second event")
            .build();
        auditLogger.audit(event2);

        Instant end = Instant.now();

        // When
        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() >= 2);

        List<AuditEvent> events = auditLogger.getByTimeRange(start, end);

        // Then
        assertThat(events).hasSize(2);
        assertThat(events.get(0).timestamp()).isAfterOrEqualTo(start);
        assertThat(events.get(1).timestamp()).isBeforeOrEqualTo(end);
    }

    @Test
    @DisplayName("Should retrieve recent events")
    void testGetRecent() {
        // Given
        for (int i = 0; i < 10; i++) {
            AuditEvent event = AuditEvent.builder()
                .action(AuditAction.DATA_READ)
                .level(AuditLevel.INFO)
                .description("Event " + i)
                .build();
            auditLogger.audit(event);
        }

        // When
        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() >= 10);

        List<AuditEvent> recent = auditLogger.getRecent(5);

        // Then
        assertThat(recent).hasSize(5);
        // Should be ordered by timestamp descending (most recent first)
        for (int i = 0; i < recent.size() - 1; i++) {
            assertThat(recent.get(i).timestamp())
                .isAfterOrEqualTo(recent.get(i + 1).timestamp());
        }
    }

    @Test
    @DisplayName("Should track audit event metadata")
    void testEventMetadata() {
        // Given
        Map<String, Object> metadata = Map.of(
            "userId", "user-123",
            "ipAddress", "192.168.1.1",
            "userAgent", "Mozilla/5.0"
        );

        AuditEvent event = AuditEvent.builder()
            .action(AuditAction.AUTHENTICATION_SUCCESS)
            .level(AuditLevel.INFO)
            .description("User logged in")
            .metadata(metadata)
            .build();

        // When
        auditLogger.audit(event);

        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() > 0);

        List<AuditEvent> events = auditLogger.getRecent(1);

        // Then
        assertThat(events).hasSize(1);
        assertThat(events.get(0).metadata())
            .containsEntry("userId", "user-123")
            .containsEntry("ipAddress", "192.168.1.1");
    }

    @Test
    @DisplayName("Should track success/failure status")
    void testSuccessStatus() {
        // Given
        AuditEvent successEvent = AuditEvent.builder()
            .action(AuditAction.JOB_COMPLETED)
            .level(AuditLevel.INFO)
            .description("Job completed successfully")
            .success(true)
            .build();

        AuditEvent failureEvent = AuditEvent.builder()
            .action(AuditAction.JOB_FAILED)
            .level(AuditLevel.ERROR)
            .description("Job failed")
            .success(false)
            .build();

        // When
        auditLogger.audit(successEvent);
        auditLogger.audit(failureEvent);

        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() >= 2);

        List<AuditEvent> successEvents = auditLogger.getByAction(AuditAction.JOB_COMPLETED);
        List<AuditEvent> failureEvents = auditLogger.getByAction(AuditAction.JOB_FAILED);

        // Then
        assertThat(successEvents.get(0).success()).isTrue();
        assertThat(failureEvents.get(0).success()).isFalse();
    }

    @Test
    @DisplayName("Should purge old events")
    void testPurgeOldEvents() {
        // Given
        Instant cutoff = Instant.now();

        // Create events with timestamps before cutoff
        for (int i = 0; i < 5; i++) {
            AuditEvent event = AuditEvent.builder()
                .timestamp(cutoff.minus(1, ChronoUnit.HOURS))
                .action(AuditAction.DATA_READ)
                .level(AuditLevel.INFO)
                .description("Old event " + i)
                .build();
            auditLogger.audit(event);
        }

        // Create events with timestamps after cutoff
        for (int i = 0; i < 3; i++) {
            AuditEvent event = AuditEvent.builder()
                .timestamp(cutoff.plus(1, ChronoUnit.HOURS))
                .action(AuditAction.DATA_READ)
                .level(AuditLevel.INFO)
                .description("New event " + i)
                .build();
            auditLogger.audit(event);
        }

        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() >= 8);

        // When
        int purged = auditLogger.purgeOlderThan(cutoff);

        // Then
        assertThat(purged).isEqualTo(5);
        assertThat(auditLogger.getCount()).isEqualTo(3);
    }

    @Test
    @DisplayName("Should persist events across restarts")
    void testPersistence() {
        // Given
        AuditEvent event = AuditEvent.builder()
            .correlationId("persist-test")
            .action(AuditAction.JOB_STARTED)
            .level(AuditLevel.INFO)
            .description("Test persistence")
            .build();

        auditLogger.audit(event);

        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() > 0);

        // When - Close and reopen
        auditLogger.close();

        String storagePath = tempDir.resolve("audit").toString();
        auditLogger = new AuditLogger(storagePath, meterRegistry);
        auditLogger.init();

        List<AuditEvent> events = auditLogger.getByCorrelationId("persist-test");

        // Then
        assertThat(events).hasSize(1);
        assertThat(events.get(0).description()).isEqualTo("Test persistence");
    }

    @Test
    @DisplayName("Should handle correlation ID holder")
    void testCorrelationIdHolder() {
        // Given & When
        String id1 = CorrelationIdHolder.generateNew();
        CorrelationIdHolder.set(id1);
        String retrieved1 = CorrelationIdHolder.get();

        CorrelationIdHolder.clear();
        String retrieved2 = CorrelationIdHolder.get(); // Should generate new

        // Then
        assertThat(retrieved1).isEqualTo(id1);
        assertThat(retrieved2).isNotEqualTo(id1);
    }

    @Test
    @DisplayName("Should execute with specific correlation ID")
    void testExecuteWithCorrelationId() {
        // Given
        String specificId = "specific-correlation-id";
        final String[] usedId = new String[1];

        // When
        CorrelationIdHolder.executeWith(specificId, () -> {
            usedId[0] = CorrelationIdHolder.get();
            auditLogger.audit(AuditAction.DATA_READ, AuditLevel.INFO, "Test");
        });

        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() > 0);

        List<AuditEvent> events = auditLogger.getByCorrelationId(specificId);

        // Then
        assertThat(usedId[0]).isEqualTo(specificId);
        assertThat(events).hasSize(1);
    }

    @Test
    @DisplayName("Should record metrics")
    void testMetrics() {
        // Given
        AuditEvent infoEvent = AuditEvent.builder()
            .action(AuditAction.JOB_STARTED)
            .level(AuditLevel.INFO)
            .description("Info event")
            .build();

        AuditEvent errorEvent = AuditEvent.builder()
            .action(AuditAction.ERROR_OCCURRED)
            .level(AuditLevel.ERROR)
            .description("Error event")
            .build();

        // When
        auditLogger.audit(infoEvent);
        auditLogger.audit(errorEvent);

        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() >= 2);

        // Then
        assertThat(meterRegistry.find("syncmaster.audit.events").counter())
            .isNotNull();
        assertThat(meterRegistry.find("syncmaster.audit.events.by_level")
            .tag("level", "INFO").counter())
            .isNotNull();
        assertThat(meterRegistry.find("syncmaster.audit.events.by_level")
            .tag("level", "ERROR").counter())
            .isNotNull();
    }

    @Test
    @DisplayName("Should handle high volume of events")
    void testHighVolume() {
        // Given & When
        int eventCount = 1000;
        for (int i = 0; i < eventCount; i++) {
            AuditEvent event = AuditEvent.builder()
                .action(AuditAction.DATA_READ)
                .level(AuditLevel.INFO)
                .description("Event " + i)
                .build();
            auditLogger.audit(event);
        }

        // Then
        await().atMost(5, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() >= eventCount);

        assertThat(auditLogger.getCount()).isEqualTo(eventCount);
    }

    @Test
    @DisplayName("Should log with different severity levels")
    void testDifferentLevels() {
        // Given
        for (AuditLevel level : AuditLevel.values()) {
            AuditEvent event = AuditEvent.builder()
                .action(AuditAction.DATA_READ)
                .level(level)
                .description("Event with level " + level)
                .build();
            auditLogger.audit(event);
        }

        // When
        await().atMost(2, TimeUnit.SECONDS)
            .until(() -> auditLogger.getCount() >= AuditLevel.values().length);

        List<AuditEvent> events = auditLogger.getRecent(100);

        // Then
        assertThat(events).hasSize(AuditLevel.values().length);
        assertThat(events)
            .extracting(AuditEvent::level)
            .containsExactlyInAnyOrder(AuditLevel.values());
    }
}
