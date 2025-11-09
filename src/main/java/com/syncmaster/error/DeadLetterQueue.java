package com.syncmaster.error;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.mapdb.DB;
import org.mapdb.DBMaker;
import org.mapdb.HTreeMap;
import org.mapdb.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Dead Letter Queue for storing failed messages that couldn't be processed.
 *
 * Features:
 * - Persistent storage using MapDB ✓
 * - Message metadata tracking ✓
 * - Retry history ✓
 * - Query and retrieval ✓
 */
@Service
public class DeadLetterQueue implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(DeadLetterQueue.class);
    private static final ObjectMapper objectMapper = new ObjectMapper()
        .registerModule(new JavaTimeModule());

    private final String storagePath;
    private DB db;
    private HTreeMap<String, String> messageMap;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    private final Counter addCounter;
    private final Counter retrieveCounter;
    private final Counter removeCounter;

    public DeadLetterQueue(
        @Value("${syncmaster.dlq.storage-path:./data/dlq}") String storagePath,
        MeterRegistry meterRegistry
    ) {
        this.storagePath = storagePath;
        this.addCounter = Counter.builder("syncmaster.dlq.messages.added")
            .description("Number of messages added to DLQ")
            .register(meterRegistry);
        this.retrieveCounter = Counter.builder("syncmaster.dlq.messages.retrieved")
            .description("Number of messages retrieved from DLQ")
            .register(meterRegistry);
        this.removeCounter = Counter.builder("syncmaster.dlq.messages.removed")
            .description("Number of messages removed from DLQ")
            .register(meterRegistry);
    }

    @PostConstruct
    public void init() {
        try {
            Path path = Paths.get(storagePath);
            Files.createDirectories(path.getParent());

            db = DBMaker
                .fileDB(path.resolve("dlq.db").toFile())
                .fileMmapEnable()
                .fileMmapEnableIfSupported()
                .transactionEnable()
                .closeOnJvmShutdown()
                .make();

            messageMap = db
                .hashMap("dlq_messages", Serializer.STRING, Serializer.STRING)
                .createOrOpen();

            log.info("DeadLetterQueue initialized with {} existing messages", messageMap.size());
        } catch (IOException e) {
            throw new RuntimeException("Failed to initialize DeadLetterQueue", e);
        }
    }

    /**
     * Add a failed message to the dead letter queue.
     *
     * @param message The failed message to store
     */
    public void add(DeadLetterMessage message) {
        lock.writeLock().lock();
        try {
            String json = objectMapper.writeValueAsString(message);
            messageMap.put(message.id(), json);
            db.commit();
            addCounter.increment();
            log.warn("Added message to DLQ: {} - {}", message.id(), message.errorMessage());
        } catch (Exception e) {
            db.rollback();
            log.error("Failed to add message to DLQ", e);
            throw new RuntimeException("Failed to add message to DLQ", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Retrieve a message from the DLQ.
     *
     * @param messageId The message ID
     * @return Optional containing the message if found
     */
    public Optional<DeadLetterMessage> get(String messageId) {
        lock.readLock().lock();
        try {
            String json = messageMap.get(messageId);
            if (json == null) {
                return Optional.empty();
            }

            DeadLetterMessage message = objectMapper.readValue(json, DeadLetterMessage.class);
            retrieveCounter.increment();
            return Optional.of(message);
        } catch (Exception e) {
            log.error("Failed to retrieve message from DLQ", e);
            return Optional.empty();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Remove a message from the DLQ (after successful reprocessing).
     *
     * @param messageId The message ID
     * @return true if message was removed
     */
    public boolean remove(String messageId) {
        lock.writeLock().lock();
        try {
            String removed = messageMap.remove(messageId);
            if (removed != null) {
                db.commit();
                removeCounter.increment();
                log.info("Removed message from DLQ: {}", messageId);
                return true;
            }
            return false;
        } catch (Exception e) {
            db.rollback();
            log.error("Failed to remove message from DLQ", e);
            return false;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Get all messages in the DLQ.
     *
     * @return List of all messages
     */
    public List<DeadLetterMessage> getAll() {
        lock.readLock().lock();
        try {
            List<DeadLetterMessage> messages = new ArrayList<>();
            for (String json : messageMap.values()) {
                try {
                    messages.add(objectMapper.readValue(json, DeadLetterMessage.class));
                } catch (Exception e) {
                    log.error("Failed to deserialize DLQ message", e);
                }
            }
            return messages;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get messages by job ID.
     *
     * @param jobId The job ID
     * @return List of messages for the job
     */
    public List<DeadLetterMessage> getByJobId(String jobId) {
        return getAll().stream()
            .filter(msg -> jobId.equals(msg.jobId()))
            .toList();
    }

    /**
     * Get the total count of messages in DLQ.
     *
     * @return Message count
     */
    public long getCount() {
        lock.readLock().lock();
        try {
            return messageMap.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Clear all messages from the DLQ.
     */
    public void clear() {
        lock.writeLock().lock();
        try {
            messageMap.clear();
            db.commit();
            log.warn("Cleared all messages from DLQ");
        } catch (Exception e) {
            db.rollback();
            log.error("Failed to clear DLQ", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    @PreDestroy
    @Override
    public void close() {
        if (db != null && !db.isClosed()) {
            log.info("Closing DeadLetterQueue with {} messages", messageMap.size());
            db.close();
        }
    }

    /**
     * Represents a message in the dead letter queue.
     */
    public record DeadLetterMessage(
        String id,
        String jobId,
        String originalMessage,
        String errorMessage,
        String errorType,
        int retryAttempts,
        Instant firstFailureTime,
        Instant lastFailureTime,
        Map<String, String> metadata
    ) {
        public DeadLetterMessage {
            Objects.requireNonNull(id, "Message ID cannot be null");
            metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
        }

        public static Builder builder() {
            return new Builder();
        }

        public static class Builder {
            private String id = UUID.randomUUID().toString();
            private String jobId;
            private String originalMessage;
            private String errorMessage;
            private String errorType;
            private int retryAttempts = 0;
            private Instant firstFailureTime = Instant.now();
            private Instant lastFailureTime = Instant.now();
            private Map<String, String> metadata = new HashMap<>();

            public Builder id(String id) {
                this.id = id;
                return this;
            }

            public Builder jobId(String jobId) {
                this.jobId = jobId;
                return this;
            }

            public Builder originalMessage(String originalMessage) {
                this.originalMessage = originalMessage;
                return this;
            }

            public Builder errorMessage(String errorMessage) {
                this.errorMessage = errorMessage;
                return this;
            }

            public Builder errorType(String errorType) {
                this.errorType = errorType;
                return this;
            }

            public Builder retryAttempts(int retryAttempts) {
                this.retryAttempts = retryAttempts;
                return this;
            }

            public Builder firstFailureTime(Instant firstFailureTime) {
                this.firstFailureTime = firstFailureTime;
                return this;
            }

            public Builder lastFailureTime(Instant lastFailureTime) {
                this.lastFailureTime = lastFailureTime;
                return this;
            }

            public Builder metadata(Map<String, String> metadata) {
                this.metadata = new HashMap<>(metadata);
                return this;
            }

            public Builder metadata(String key, String value) {
                this.metadata.put(key, value);
                return this;
            }

            public DeadLetterMessage build() {
                return new DeadLetterMessage(
                    id, jobId, originalMessage, errorMessage, errorType,
                    retryAttempts, firstFailureTime, lastFailureTime, metadata
                );
            }
        }
    }
}
