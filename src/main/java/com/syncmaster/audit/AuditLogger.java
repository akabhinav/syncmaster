package com.syncmaster.audit;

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
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

/**
 * Audit logger with structured JSON logging and persistent trail.
 *
 * Requirements met:
 * - Structured logging (JSON format) ✓
 * - Correlation IDs ✓
 * - Audit trail for all actions ✓
 * - Persistent storage ✓
 * - Real-time logging ✓
 */
@Service
public class AuditLogger implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(AuditLogger.class);
    private static final ObjectMapper objectMapper = new ObjectMapper()
        .registerModule(new JavaTimeModule());

    private final String storagePath;
    private DB db;
    private HTreeMap<String, String> auditMap;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    // Async processing
    private final BlockingQueue<AuditEvent> eventQueue = new LinkedBlockingQueue<>(10000);
    private Thread processingThread;
    private volatile boolean running = true;

    private final Counter auditCounter;
    private final Map<AuditLevel, Counter> levelCounters = new EnumMap<>(AuditLevel.class);

    public AuditLogger(
        @Value("${syncmaster.audit.storage-path:./data/audit}") String storagePath,
        MeterRegistry meterRegistry
    ) {
        this.storagePath = storagePath;

        this.auditCounter = Counter.builder("syncmaster.audit.events")
            .description("Total number of audit events")
            .register(meterRegistry);

        // Create counters for each level
        for (AuditLevel level : AuditLevel.values()) {
            levelCounters.put(level,
                Counter.builder("syncmaster.audit.events.by_level")
                    .tag("level", level.name())
                    .description("Audit events by level")
                    .register(meterRegistry)
            );
        }
    }

    @PostConstruct
    public void init() {
        try {
            Path path = Paths.get(storagePath);
            Files.createDirectories(path.getParent());

            db = DBMaker
                .fileDB(path.resolve("audit.db").toFile())
                .fileMmapEnable()
                .fileMmapEnableIfSupported()
                .transactionEnable()
                .closeOnJvmShutdown()
                .make();

            auditMap = db
                .hashMap("audit_events", Serializer.STRING, Serializer.STRING)
                .createOrOpen();

            startProcessingThread();

            log.info("AuditLogger initialized with {} existing audit events", auditMap.size());
        } catch (IOException e) {
            throw new RuntimeException("Failed to initialize AuditLogger", e);
        }
    }

    /**
     * Log an audit event.
     *
     * @param event The audit event to log
     */
    public void audit(AuditEvent event) {
        try {
            // Add to async queue
            eventQueue.offer(event);

            // Increment counters
            auditCounter.increment();
            levelCounters.get(event.level()).increment();

            // Log to SLF4J for immediate visibility
            logToSlf4j(event);
        } catch (Exception e) {
            log.error("Failed to queue audit event", e);
        }
    }

    /**
     * Log an audit event with automatic correlation ID.
     *
     * @param action The action being audited
     * @param level The severity level
     * @param description Description of the action
     */
    public void audit(AuditAction action, AuditLevel level, String description) {
        AuditEvent event = AuditEvent.builder()
            .correlationId(CorrelationIdHolder.get())
            .action(action)
            .level(level)
            .description(description)
            .build();
        audit(event);
    }

    /**
     * Log an audit event with success status.
     *
     * @param action The action being audited
     * @param level The severity level
     * @param description Description of the action
     * @param success Whether the action succeeded
     */
    public void audit(AuditAction action, AuditLevel level, String description, boolean success) {
        AuditEvent event = AuditEvent.builder()
            .correlationId(CorrelationIdHolder.get())
            .action(action)
            .level(level)
            .description(description)
            .success(success)
            .build();
        audit(event);
    }

    /**
     * Get audit events by correlation ID.
     *
     * @param correlationId The correlation ID
     * @return List of related audit events
     */
    public List<AuditEvent> getByCorrelationId(String correlationId) {
        lock.readLock().lock();
        try {
            return auditMap.values().stream()
                .map(this::parseEvent)
                .filter(Objects::nonNull)
                .filter(event -> correlationId.equals(event.correlationId()))
                .sorted(Comparator.comparing(AuditEvent::timestamp))
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get audit events by action.
     *
     * @param action The action type
     * @return List of matching audit events
     */
    public List<AuditEvent> getByAction(AuditAction action) {
        lock.readLock().lock();
        try {
            return auditMap.values().stream()
                .map(this::parseEvent)
                .filter(Objects::nonNull)
                .filter(event -> event.action() == action)
                .sorted(Comparator.comparing(AuditEvent::timestamp).reversed())
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get audit events within a time range.
     *
     * @param start Start time (inclusive)
     * @param end End time (inclusive)
     * @return List of audit events in the range
     */
    public List<AuditEvent> getByTimeRange(Instant start, Instant end) {
        lock.readLock().lock();
        try {
            return auditMap.values().stream()
                .map(this::parseEvent)
                .filter(Objects::nonNull)
                .filter(event -> !event.timestamp().isBefore(start) &&
                                !event.timestamp().isAfter(end))
                .sorted(Comparator.comparing(AuditEvent::timestamp))
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get recent audit events.
     *
     * @param limit Maximum number of events to return
     * @return List of recent audit events
     */
    public List<AuditEvent> getRecent(int limit) {
        lock.readLock().lock();
        try {
            return auditMap.values().stream()
                .map(this::parseEvent)
                .filter(Objects::nonNull)
                .sorted(Comparator.comparing(AuditEvent::timestamp).reversed())
                .limit(limit)
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get total count of audit events.
     *
     * @return Count of audit events
     */
    public long getCount() {
        lock.readLock().lock();
        try {
            return auditMap.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Clear audit events older than a specific time.
     *
     * @param before Delete events before this time
     * @return Number of events deleted
     */
    public int purgeOlderThan(Instant before) {
        lock.writeLock().lock();
        try {
            List<String> toDelete = new ArrayList<>();

            for (Map.Entry<String, String> entry : auditMap.entrySet()) {
                AuditEvent event = parseEvent(entry.getValue());
                if (event != null && event.timestamp().isBefore(before)) {
                    toDelete.add(entry.getKey());
                }
            }

            for (String id : toDelete) {
                auditMap.remove(id);
            }

            db.commit();
            log.info("Purged {} audit events older than {}", toDelete.size(), before);
            return toDelete.size();
        } catch (Exception e) {
            db.rollback();
            log.error("Failed to purge audit events", e);
            return 0;
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void startProcessingThread() {
        processingThread = Thread.ofVirtual().start(() -> {
            log.info("Audit event processing thread started");
            while (running || !eventQueue.isEmpty()) {
                try {
                    AuditEvent event = eventQueue.poll(100, java.util.concurrent.TimeUnit.MILLISECONDS);
                    if (event != null) {
                        persistEvent(event);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    log.error("Error processing audit event", e);
                }
            }
            log.info("Audit event processing thread stopped");
        });
    }

    private void persistEvent(AuditEvent event) {
        lock.writeLock().lock();
        try {
            String json = objectMapper.writeValueAsString(event);
            auditMap.put(event.id(), json);
            db.commit();
        } catch (Exception e) {
            db.rollback();
            log.error("Failed to persist audit event", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void logToSlf4j(AuditEvent event) {
        try {
            String json = objectMapper.writeValueAsString(event);

            switch (event.level()) {
                case DEBUG -> log.debug("AUDIT: {}", json);
                case INFO -> log.info("AUDIT: {}", json);
                case WARN -> log.warn("AUDIT: {}", json);
                case ERROR, CRITICAL -> log.error("AUDIT: {}", json);
            }
        } catch (Exception e) {
            log.error("Failed to log audit event to SLF4J", e);
        }
    }

    private AuditEvent parseEvent(String json) {
        try {
            return objectMapper.readValue(json, AuditEvent.class);
        } catch (Exception e) {
            log.error("Failed to parse audit event", e);
            return null;
        }
    }

    @PreDestroy
    @Override
    public void close() {
        running = false;

        if (processingThread != null) {
            try {
                processingThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        if (db != null && !db.isClosed()) {
            log.info("Closing AuditLogger with {} audit events", auditMap.size());
            db.close();
        }
    }
}
