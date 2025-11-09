package com.syncmaster.error;

import com.syncmaster.error.DeadLetterQueue.DeadLetterMessage;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.*;

/**
 * Comprehensive tests for DeadLetterQueue.
 */
class DeadLetterQueueTest {

    @TempDir
    Path tempDir;

    private DeadLetterQueue dlq;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        String storagePath = tempDir.resolve("dlq").toString();
        dlq = new DeadLetterQueue(storagePath, meterRegistry);
        dlq.init();
    }

    @AfterEach
    void tearDown() {
        if (dlq != null) {
            dlq.close();
        }
    }

    @Test
    @DisplayName("Should add and retrieve message")
    void testAddAndRetrieve() {
        // Given
        DeadLetterMessage message = DeadLetterMessage.builder()
            .id("msg-1")
            .jobId("job-1")
            .originalMessage("original data")
            .errorMessage("Connection timeout")
            .errorType("TRANSIENT")
            .retryAttempts(3)
            .build();

        // When
        dlq.add(message);
        Optional<DeadLetterMessage> retrieved = dlq.get("msg-1");

        // Then
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().id()).isEqualTo("msg-1");
        assertThat(retrieved.get().jobId()).isEqualTo("job-1");
        assertThat(retrieved.get().errorMessage()).isEqualTo("Connection timeout");
        assertThat(retrieved.get().retryAttempts()).isEqualTo(3);
    }

    @Test
    @DisplayName("Should return empty Optional for non-existent message")
    void testGetNonExistent() {
        // When
        Optional<DeadLetterMessage> result = dlq.get("non-existent");

        // Then
        assertThat(result).isEmpty();
    }

    @Test
    @DisplayName("Should remove message")
    void testRemoveMessage() {
        // Given
        DeadLetterMessage message = DeadLetterMessage.builder()
            .id("msg-1")
            .jobId("job-1")
            .originalMessage("data")
            .errorMessage("error")
            .build();

        dlq.add(message);

        // When
        boolean removed = dlq.remove("msg-1");

        // Then
        assertThat(removed).isTrue();
        assertThat(dlq.get("msg-1")).isEmpty();
    }

    @Test
    @DisplayName("Should return false when removing non-existent message")
    void testRemoveNonExistent() {
        // When
        boolean removed = dlq.remove("non-existent");

        // Then
        assertThat(removed).isFalse();
    }

    @Test
    @DisplayName("Should get all messages")
    void testGetAll() {
        // Given
        for (int i = 0; i < 5; i++) {
            DeadLetterMessage message = DeadLetterMessage.builder()
                .id("msg-" + i)
                .jobId("job-" + i)
                .originalMessage("data-" + i)
                .errorMessage("error-" + i)
                .build();
            dlq.add(message);
        }

        // When
        List<DeadLetterMessage> messages = dlq.getAll();

        // Then
        assertThat(messages).hasSize(5);
        assertThat(messages)
            .extracting(DeadLetterMessage::id)
            .containsExactlyInAnyOrder("msg-0", "msg-1", "msg-2", "msg-3", "msg-4");
    }

    @Test
    @DisplayName("Should get messages by job ID")
    void testGetByJobId() {
        // Given
        for (int i = 0; i < 10; i++) {
            String jobId = i < 5 ? "job-A" : "job-B";
            DeadLetterMessage message = DeadLetterMessage.builder()
                .id("msg-" + i)
                .jobId(jobId)
                .originalMessage("data-" + i)
                .errorMessage("error-" + i)
                .build();
            dlq.add(message);
        }

        // When
        List<DeadLetterMessage> jobAMessages = dlq.getByJobId("job-A");
        List<DeadLetterMessage> jobBMessages = dlq.getByJobId("job-B");

        // Then
        assertThat(jobAMessages).hasSize(5);
        assertThat(jobBMessages).hasSize(5);
        assertThat(jobAMessages).allMatch(msg -> msg.jobId().equals("job-A"));
        assertThat(jobBMessages).allMatch(msg -> msg.jobId().equals("job-B"));
    }

    @Test
    @DisplayName("Should get count of messages")
    void testGetCount() {
        // Given
        for (int i = 0; i < 7; i++) {
            DeadLetterMessage message = DeadLetterMessage.builder()
                .id("msg-" + i)
                .jobId("job-1")
                .originalMessage("data")
                .errorMessage("error")
                .build();
            dlq.add(message);
        }

        // When
        long count = dlq.getCount();

        // Then
        assertThat(count).isEqualTo(7);
    }

    @Test
    @DisplayName("Should clear all messages")
    void testClearAll() {
        // Given
        for (int i = 0; i < 5; i++) {
            DeadLetterMessage message = DeadLetterMessage.builder()
                .id("msg-" + i)
                .jobId("job-1")
                .originalMessage("data")
                .errorMessage("error")
                .build();
            dlq.add(message);
        }

        assertThat(dlq.getCount()).isEqualTo(5);

        // When
        dlq.clear();

        // Then
        assertThat(dlq.getCount()).isZero();
        assertThat(dlq.getAll()).isEmpty();
    }

    @Test
    @DisplayName("Should persist messages across restarts")
    void testPersistence() {
        // Given
        DeadLetterMessage message = DeadLetterMessage.builder()
            .id("persist-test")
            .jobId("job-1")
            .originalMessage("important data")
            .errorMessage("system failure")
            .retryAttempts(5)
            .build();

        dlq.add(message);

        // When - Close and reopen
        dlq.close();

        String storagePath = tempDir.resolve("dlq").toString();
        dlq = new DeadLetterQueue(storagePath, meterRegistry);
        dlq.init();

        Optional<DeadLetterMessage> retrieved = dlq.get("persist-test");

        // Then
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().originalMessage()).isEqualTo("important data");
        assertThat(retrieved.get().retryAttempts()).isEqualTo(5);
    }

    @Test
    @DisplayName("Should store message metadata")
    void testMetadata() {
        // Given
        DeadLetterMessage message = DeadLetterMessage.builder()
            .id("metadata-test")
            .jobId("job-1")
            .originalMessage("data")
            .errorMessage("error")
            .metadata(Map.of(
                "source", "kafka-topic",
                "partition", "3",
                "offset", "12345"
            ))
            .build();

        // When
        dlq.add(message);
        Optional<DeadLetterMessage> retrieved = dlq.get("metadata-test");

        // Then
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().metadata())
            .containsEntry("source", "kafka-topic")
            .containsEntry("partition", "3")
            .containsEntry("offset", "12345");
    }

    @Test
    @DisplayName("Should track failure times")
    void testFailureTimes() {
        // Given
        Instant firstFailure = Instant.now().minusSeconds(3600);
        Instant lastFailure = Instant.now();

        DeadLetterMessage message = DeadLetterMessage.builder()
            .id("time-test")
            .jobId("job-1")
            .originalMessage("data")
            .errorMessage("error")
            .firstFailureTime(firstFailure)
            .lastFailureTime(lastFailure)
            .build();

        // When
        dlq.add(message);
        Optional<DeadLetterMessage> retrieved = dlq.get("time-test");

        // Then
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().firstFailureTime()).isEqualTo(firstFailure);
        assertThat(retrieved.get().lastFailureTime()).isEqualTo(lastFailure);
    }

    @Test
    @DisplayName("Should handle large number of messages")
    void testLargeScale() {
        // Given & When
        int messageCount = 1000;
        for (int i = 0; i < messageCount; i++) {
            DeadLetterMessage message = DeadLetterMessage.builder()
                .id("msg-" + i)
                .jobId("job-" + (i % 10))
                .originalMessage("data-" + i)
                .errorMessage("error-" + i)
                .build();
            dlq.add(message);
        }

        // Then
        assertThat(dlq.getCount()).isEqualTo(messageCount);

        // Verify we can retrieve specific messages
        Optional<DeadLetterMessage> msg500 = dlq.get("msg-500");
        assertThat(msg500).isPresent();
        assertThat(msg500.get().originalMessage()).isEqualTo("data-500");
    }

    @Test
    @DisplayName("Should record metrics")
    void testMetrics() {
        // Given
        DeadLetterMessage message = DeadLetterMessage.builder()
            .id("metrics-test")
            .jobId("job-1")
            .originalMessage("data")
            .errorMessage("error")
            .build();

        // When
        dlq.add(message);
        dlq.get("metrics-test");
        dlq.remove("metrics-test");

        // Then - Check metrics were recorded
        assertThat(meterRegistry.find("syncmaster.dlq.messages.added").counter())
            .isNotNull();
        assertThat(meterRegistry.find("syncmaster.dlq.messages.retrieved").counter())
            .isNotNull();
        assertThat(meterRegistry.find("syncmaster.dlq.messages.removed").counter())
            .isNotNull();
    }
}
