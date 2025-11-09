# SyncMaster Components - Usage Examples

## Component 11: Checkpoint Manager

### Basic Usage
```java
@Autowired
private CheckpointManager checkpointManager;

// Create and save a checkpoint
Checkpoint checkpoint = Checkpoint.builder()
    .jobId("sync-job-123")
    .lastTimestamp(Instant.now())
    .lastId("record-1000")
    .recordsProcessed(1000L)
    .state(Map.of("offset", 500, "partition", 2))
    .build();

checkpointManager.saveCheckpoint(checkpoint);

// Retrieve checkpoint
Optional<Checkpoint> retrieved = checkpointManager.getCheckpoint("sync-job-123");

// Update checkpoint
Checkpoint updated = checkpoint.withRecordsProcessed(2000L);
checkpointManager.saveCheckpoint(updated);
```

---

## Component 14: Error Handler & Retry Manager

### Retry Manager
```java
@Autowired
private RetryManager retryManager;

// Execute with retry
RetryPolicy policy = RetryPolicy.builder()
    .maxRetries(3)
    .initialDelay(Duration.ofSeconds(1))
    .backoffMultiplier(2.0)
    .build();

String result = retryManager.executeWithRetry(() -> {
    return performRiskyOperation();
}, policy);
```

### Circuit Breaker
```java
@Autowired
private CircuitBreaker circuitBreaker;

// Execute through circuit breaker
String result = circuitBreaker.execute(() -> {
    return callExternalService();
});

// Check circuit state
CircuitBreaker.State state = circuitBreaker.getState();
```

### Dead Letter Queue
```java
@Autowired
private DeadLetterQueue deadLetterQueue;

// Add failed message
DeadLetterMessage message = DeadLetterMessage.builder()
    .jobId("job-1")
    .originalMessage("failed data")
    .errorMessage("Connection timeout")
    .errorType("TRANSIENT")
    .retryAttempts(3)
    .build();

deadLetterQueue.add(message);

// Retrieve messages by job
List<DeadLetterMessage> messages = deadLetterQueue.getByJobId("job-1");
```

---

## Component 15: State Manager

### Basic State Management
```java
@Autowired
private StateManager stateManager;

// Update job state
stateManager.updateState("job-1", JobState.RUNNING);

// Get current state
JobState state = stateManager.getState("job-1");

// Add execution history
ExecutionHistory history = ExecutionHistory.builder()
    .executionId("exec-1")
    .jobId("job-1")
    .startTime(Instant.now().minusSeconds(300))
    .endTime(Instant.now())
    .state(JobState.COMPLETED)
    .recordsProcessed(1000)
    .build();

stateManager.addExecutionHistory(history);

// Get jobs by state
List<String> runningJobs = stateManager.getJobsByState(JobState.RUNNING);

// Get state statistics
Map<JobState, Long> stats = stateManager.getStateStatistics();
```

---

## Component 19: Configuration Manager

### Save and Load Configuration
```java
@Autowired
private ConfigurationManager configManager;

// Create configuration
SyncConfig config = SyncConfig.builder()
    .id("db-sync-config")
    .name("Database Sync Configuration")
    .enabled(true)
    .properties(Map.of(
        "batchSize", 1000,
        "timeout", 30000,
        "source", "postgresql",
        "destination", "kafka"
    ))
    .secrets(Map.of(
        "dbPassword", "secret-password",
        "apiKey", "secret-key"
    ))
    .build();

// Save as JSON
configManager.saveConfiguration(config, "json");

// Save as YAML
configManager.saveConfiguration(config, "yaml");

// Load configuration
Optional<SyncConfig> loaded = configManager.getConfiguration("db-sync-config");

// Register change listener
configManager.addChangeListener((configId, oldConfig, newConfig) -> {
    log.info("Configuration {} changed", configId);
});
```

---

## Component 17: Metrics & Monitoring

### Job Metrics
```java
@Autowired
private MetricsCollector metricsCollector;

// Start job metrics
metricsCollector.startJobMetrics("job-1");

// Record operations
metricsCollector.recordProcessed("job-1", 100);
metricsCollector.recordFailed("job-1", 5);
metricsCollector.recordBytes("job-1", 1024 * 1024); // 1 MB
metricsCollector.recordError("job-1");

// Complete job
JobMetrics metrics = metricsCollector.completeJobMetrics("job-1", true);

System.out.println("Records processed: " + metrics.recordsProcessed());
System.out.println("Duration: " + metrics.duration().getSeconds() + "s");
System.out.println("Throughput: " + metrics.recordsPerSecond() + " records/s");
```

### System Metrics
```java
// Get current system metrics
SystemMetrics sysMetrics = metricsCollector.getSystemMetrics();

System.out.println("CPU Usage: " + sysMetrics.cpuUsage() + "%");
System.out.println("Memory Used: " + sysMetrics.memoryUsed() / (1024 * 1024) + " MB");
System.out.println("Active Threads: " + sysMetrics.activeThreads());
System.out.println("Virtual Threads: " + sysMetrics.virtualThreads());
```

---

## Component 18: Logger & Audit Trail

### Basic Audit Logging
```java
@Autowired
private AuditLogger auditLogger;

// Log with automatic correlation ID
auditLogger.audit(
    AuditAction.JOB_STARTED,
    AuditLevel.INFO,
    "Job started successfully"
);

// Log with custom event
AuditEvent event = AuditEvent.builder()
    .correlationId(CorrelationIdHolder.get())
    .action(AuditAction.CONFIG_UPDATED)
    .level(AuditLevel.INFO)
    .actor("admin-user")
    .resource("db-sync-config")
    .description("Updated batch size to 2000")
    .success(true)
    .metadata(Map.of("oldValue", 1000, "newValue", 2000))
    .build();

auditLogger.audit(event);
```

### Correlation ID Tracking
```java
// Set correlation ID for request
CorrelationIdHolder.set("req-" + UUID.randomUUID());

// All audit logs will use this correlation ID
auditLogger.audit(AuditAction.DATA_READ, AuditLevel.INFO, "Reading data");
auditLogger.audit(AuditAction.DATA_TRANSFORMED, AuditLevel.INFO, "Transforming data");
auditLogger.audit(AuditAction.DATA_WRITTEN, AuditLevel.INFO, "Writing data");

// Clear correlation ID
CorrelationIdHolder.clear();
```

### Execute with Correlation ID
```java
CorrelationIdHolder.executeWith("specific-id", () -> {
    // All operations here will share the same correlation ID
    auditLogger.audit(AuditAction.JOB_STARTED, AuditLevel.INFO, "Job started");
    performOperations();
    auditLogger.audit(AuditAction.JOB_COMPLETED, AuditLevel.INFO, "Job completed");
});
```

### Query Audit Trail
```java
// Get events by correlation ID
List<AuditEvent> relatedEvents = 
    auditLogger.getByCorrelationId("req-123");

// Get events by action
List<AuditEvent> jobStarts = 
    auditLogger.getByAction(AuditAction.JOB_STARTED);

// Get events by time range
Instant start = Instant.now().minus(1, ChronoUnit.HOURS);
Instant end = Instant.now();
List<AuditEvent> recentEvents = 
    auditLogger.getByTimeRange(start, end);

// Get recent events
List<AuditEvent> last100 = auditLogger.getRecent(100);

// Purge old events
int purged = auditLogger.purgeOlderThan(
    Instant.now().minus(30, ChronoUnit.DAYS)
);
```

---

## Integrated Usage Example

### Complete Job Execution with All Components

```java
@Service
public class SyncJobExecutor {
    
    @Autowired private CheckpointManager checkpointManager;
    @Autowired private StateManager stateManager;
    @Autowired private MetricsCollector metricsCollector;
    @Autowired private AuditLogger auditLogger;
    @Autowired private RetryManager retryManager;
    @Autowired private ConfigurationManager configManager;
    
    public void executeSyncJob(String jobId) {
        // Set correlation ID
        CorrelationIdHolder.set("job-" + jobId);
        
        try {
            // Load configuration
            SyncConfig config = configManager.getConfiguration(jobId)
                .orElseThrow(() -> new IllegalArgumentException("Config not found"));
            
            // Update state
            stateManager.updateState(jobId, JobState.RUNNING);
            auditLogger.audit(AuditAction.JOB_STARTED, AuditLevel.INFO, 
                "Job started with config: " + config.name());
            
            // Start metrics
            metricsCollector.startJobMetrics(jobId);
            
            // Get last checkpoint
            Optional<Checkpoint> lastCheckpoint = 
                checkpointManager.getCheckpoint(jobId);
            
            Instant startTime = Instant.now();
            long recordsProcessed = 0;
            
            // Execute with retry
            RetryPolicy retryPolicy = RetryPolicy.builder()
                .maxRetries(3)
                .initialDelay(Duration.ofSeconds(1))
                .build();
            
            recordsProcessed = retryManager.executeWithRetry(() -> {
                return processRecords(jobId, lastCheckpoint);
            }, retryPolicy);
            
            // Update metrics
            metricsCollector.recordProcessed(jobId, recordsProcessed);
            
            // Save checkpoint
            Checkpoint checkpoint = Checkpoint.builder()
                .jobId(jobId)
                .lastTimestamp(Instant.now())
                .recordsProcessed(recordsProcessed)
                .build();
            checkpointManager.saveCheckpoint(checkpoint);
            
            // Update state
            stateManager.updateState(jobId, JobState.COMPLETED);
            
            // Add execution history
            ExecutionHistory history = ExecutionHistory.builder()
                .executionId(UUID.randomUUID().toString())
                .jobId(jobId)
                .startTime(startTime)
                .endTime(Instant.now())
                .state(JobState.COMPLETED)
                .recordsProcessed(recordsProcessed)
                .build();
            stateManager.addExecutionHistory(history);
            
            // Complete metrics
            JobMetrics metrics = metricsCollector.completeJobMetrics(jobId, true);
            
            // Audit completion
            auditLogger.audit(AuditAction.JOB_COMPLETED, AuditLevel.INFO,
                String.format("Job completed. Processed %d records in %.2f seconds",
                    metrics.recordsProcessed(), 
                    metrics.duration().toMillis() / 1000.0));
            
        } catch (Exception e) {
            // Handle failure
            stateManager.updateState(jobId, JobState.FAILED);
            metricsCollector.recordError(jobId);
            metricsCollector.completeJobMetrics(jobId, false);
            
            auditLogger.audit(AuditAction.JOB_FAILED, AuditLevel.ERROR,
                "Job failed: " + e.getMessage(), false);
            
            throw new RuntimeException("Job execution failed", e);
            
        } finally {
            CorrelationIdHolder.clear();
        }
    }
    
    private long processRecords(String jobId, Optional<Checkpoint> lastCheckpoint) {
        // Implementation here
        return 1000;
    }
}
```

---

## Spring Configuration

### application.properties
```properties
# Checkpoint Manager
syncmaster.checkpoint.storage-path=./data/checkpoints

# State Manager
syncmaster.state.storage-path=./data/state

# Configuration Manager
syncmaster.config.path=./config
syncmaster.config.hot-reload=true
syncmaster.config.encryption.password=${SYNCMASTER_ENCRYPTION_PASSWORD:syncmaster-secret}

# Audit Logger
syncmaster.audit.storage-path=./data/audit

# Dead Letter Queue
syncmaster.dlq.storage-path=./data/dlq

# Metrics (Prometheus)
management.endpoints.web.exposure.include=health,info,metrics,prometheus
management.metrics.export.prometheus.enabled=true
```

### Spring Boot Application
```java
@SpringBootApplication
public class SyncMasterApplication {
    
    public static void main(String[] args) {
        SpringApplication.run(SyncMasterApplication.class, args);
    }
    
    @Bean
    public MeterRegistry meterRegistry() {
        return new SimpleMeterRegistry();
    }
}
```

---

## Testing Examples

### Unit Test Example
```java
@Test
void testCheckpointSaveAndRetrieve() {
    // Given
    Checkpoint checkpoint = Checkpoint.builder()
        .jobId("test-job")
        .lastTimestamp(Instant.now())
        .recordsProcessed(100L)
        .build();
    
    // When
    checkpointManager.saveCheckpoint(checkpoint);
    Optional<Checkpoint> retrieved = checkpointManager.getCheckpoint("test-job");
    
    // Then
    assertThat(retrieved).isPresent();
    assertThat(retrieved.get().recordsProcessed()).isEqualTo(100L);
}
```

### Performance Test Example
```java
@Test
void testStateTransitionPerformance() {
    // Given
    String jobId = "perf-test";
    
    // When
    long startTime = System.nanoTime();
    stateManager.updateState(jobId, JobState.RUNNING);
    long duration = (System.nanoTime() - startTime) / 1_000_000;
    
    // Then
    assertThat(duration).isLessThan(5); // < 5ms requirement
}
```

### Concurrency Test Example
```java
@Test
void testConcurrentCheckpoints() throws InterruptedException {
    int threadCount = 50;
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    CountDownLatch latch = new CountDownLatch(threadCount);
    
    for (int i = 0; i < threadCount; i++) {
        int threadId = i;
        executor.submit(() -> {
            try {
                Checkpoint checkpoint = Checkpoint.builder()
                    .jobId("job-" + threadId)
                    .recordsProcessed(threadId)
                    .build();
                checkpointManager.saveCheckpoint(checkpoint);
            } finally {
                latch.countDown();
            }
        });
    }
    
    latch.await(10, TimeUnit.SECONDS);
    assertThat(checkpointManager.getCheckpointCount()).isEqualTo(threadCount);
}
```

---

## Best Practices

1. **Always use correlation IDs** for tracing related operations
2. **Validate configurations** before use
3. **Handle errors gracefully** with retry and circuit breaker
4. **Monitor metrics** regularly for system health
5. **Audit all critical operations** for compliance
6. **Save checkpoints frequently** to enable resume on failure
7. **Clean up old audit data** periodically to manage storage
8. **Use appropriate retry policies** based on operation type
9. **Track state transitions** for job monitoring
10. **Configure appropriate storage paths** for production
