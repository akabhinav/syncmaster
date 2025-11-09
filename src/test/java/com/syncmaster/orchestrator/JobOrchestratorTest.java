package com.syncmaster.orchestrator;

import com.syncmaster.checkpoint.CheckpointManager;
import com.syncmaster.engine.JobPriority;
import com.syncmaster.engine.VirtualThreadSyncEngine;
import com.syncmaster.state.JobState;
import com.syncmaster.state.StateManager;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

class JobOrchestratorTest {

    private JobOrchestrator orchestrator;
    private VirtualThreadSyncEngine syncEngine;
    private StateManager stateManager;
    private CheckpointManager checkpointManager;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        syncEngine = new VirtualThreadSyncEngine(10000, 30, meterRegistry);
        stateManager = new StateManager("./test-data/state", meterRegistry);
        checkpointManager = new CheckpointManager("./test-data/checkpoints");

        stateManager.init();
        checkpointManager.init();

        orchestrator = new JobOrchestrator(syncEngine, stateManager, checkpointManager, meterRegistry);
    }

    // ==================== JOB LIFECYCLE TESTS ====================

    @Test
    void testCreateJob() {
        var pipeline = createSimplePipeline("test-pipeline");
        orchestrator.registerPipeline("test-pipeline", pipeline);

        var job = orchestrator.createJob(
            "job-1",
            "test-pipeline",
            JobPriority.NORMAL,
            Map.of("input", "value")
        );

        assertThat(job).isNotNull();
        assertThat(job.jobId()).isEqualTo("job-1");
        assertThat(job.pipelineName()).isEqualTo("test-pipeline");
        assertThat(job.state()).isEqualTo(JobState.PENDING);
        assertThat(job.priority()).isEqualTo(JobPriority.NORMAL);
    }

    @Test
    void testStartJob() throws Exception {
        AtomicInteger stepExecuted = new AtomicInteger(0);

        var pipeline = JobOrchestrator.pipelineBuilder()
            .name("start-test")
            .addStep("step1", ctx -> {
                stepExecuted.incrementAndGet();
                return "result1";
            })
            .build();

        orchestrator.registerPipeline("start-test", pipeline);

        var job = orchestrator.createJob("start-job", "start-test",
            JobPriority.NORMAL, Map.of());

        CompletableFuture<JobOrchestrator.JobExecutionResult> future = orchestrator.startJob("start-job");

        JobOrchestrator.JobExecutionResult result = future.get(5, TimeUnit.SECONDS);

        assertThat(result.success()).isTrue();
        assertThat(stepExecuted.get()).isEqualTo(1);
    }

    @Test
    void testStopJob() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);

        var pipeline = JobOrchestrator.pipelineBuilder()
            .name("stop-test")
            .addStep("step1", ctx -> {
                try {
                    latch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return "result";
            })
            .build();

        orchestrator.registerPipeline("stop-test", pipeline);

        var job = orchestrator.createJob("stop-job", "stop-test",
            JobPriority.NORMAL, Map.of());

        CompletableFuture<JobOrchestrator.JobExecutionResult> future = orchestrator.startJob("stop-job");

        // Give it a moment to start
        Thread.sleep(100);

        orchestrator.stopJob("stop-job");

        var jobInfo = orchestrator.getJob("stop-job");
        assertThat(jobInfo).isPresent();
        assertThat(jobInfo.get().state()).isEqualTo(JobState.CANCELLED);

        latch.countDown();
    }

    @Test
    void testPauseAndResumeJob() throws Exception {
        var pipeline = createSimplePipeline("pause-test");
        orchestrator.registerPipeline("pause-test", pipeline);

        var job = orchestrator.createJob("pause-job", "pause-test",
            JobPriority.NORMAL, Map.of());

        CompletableFuture<JobOrchestrator.JobExecutionResult> future = orchestrator.startJob("pause-job");

        // Wait for job to complete
        future.get(5, TimeUnit.SECONDS);

        // Create another job to pause
        var job2 = orchestrator.createJob("pause-job-2", "pause-test",
            JobPriority.NORMAL, Map.of());

        orchestrator.pauseJob("pause-job-2");

        var jobInfo = orchestrator.getJob("pause-job-2");
        assertThat(jobInfo).isPresent();
        assertThat(jobInfo.get().state()).isEqualTo(JobState.PAUSED);

        // Resume
        CompletableFuture<JobOrchestrator.JobExecutionResult> resumeFuture =
            orchestrator.resumeJob("pause-job-2");

        JobOrchestrator.JobExecutionResult result = resumeFuture.get(5, TimeUnit.SECONDS);
        assertThat(result.success()).isTrue();
    }

    @Test
    void testDeleteJob() {
        var pipeline = createSimplePipeline("delete-test");
        orchestrator.registerPipeline("delete-test", pipeline);

        var job = orchestrator.createJob("delete-job", "delete-test",
            JobPriority.NORMAL, Map.of());

        boolean deleted = orchestrator.deleteJob("delete-job");
        assertThat(deleted).isTrue();

        var jobInfo = orchestrator.getJob("delete-job");
        assertThat(jobInfo).isEmpty();
    }

    // ==================== PIPELINE EXECUTION TESTS ====================

    @Test
    void testSequentialExecution() throws Exception {
        List<String> executionOrder = Collections.synchronizedList(new ArrayList<>());

        var pipeline = JobOrchestrator.pipelineBuilder()
            .name("sequential-test")
            .addStep("step1", ctx -> {
                executionOrder.add("step1");
                return "result1";
            })
            .addStep("step2", ctx -> {
                executionOrder.add("step2");
                return "result2";
            })
            .addStep("step3", ctx -> {
                executionOrder.add("step3");
                return "result3";
            })
            .build();

        orchestrator.registerPipeline("sequential-test", pipeline);

        var job = orchestrator.createJob("seq-job", "sequential-test",
            JobPriority.NORMAL, Map.of());

        CompletableFuture<JobOrchestrator.JobExecutionResult> future = orchestrator.startJob("seq-job");
        JobOrchestrator.JobExecutionResult result = future.get(5, TimeUnit.SECONDS);

        assertThat(result.success()).isTrue();
        assertThat(executionOrder).containsExactly("step1", "step2", "step3");
    }

    @Test
    void testParallelExecution() throws Exception {
        AtomicInteger concurrentExecutions = new AtomicInteger(0);
        AtomicInteger maxConcurrent = new AtomicInteger(0);

        List<Function<Map<String, Object>, Object>> subActions = Arrays.asList(
            ctx -> {
                int current = concurrentExecutions.incrementAndGet();
                maxConcurrent.updateAndGet(max -> Math.max(max, current));
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                concurrentExecutions.decrementAndGet();
                return "action1";
            },
            ctx -> {
                int current = concurrentExecutions.incrementAndGet();
                maxConcurrent.updateAndGet(max -> Math.max(max, current));
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                concurrentExecutions.decrementAndGet();
                return "action2";
            },
            ctx -> {
                int current = concurrentExecutions.incrementAndGet();
                maxConcurrent.updateAndGet(max -> Math.max(max, current));
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                concurrentExecutions.decrementAndGet();
                return "action3";
            }
        );

        var pipeline = JobOrchestrator.pipelineBuilder()
            .name("parallel-test")
            .addParallelStep("parallel-step", subActions)
            .build();

        orchestrator.registerPipeline("parallel-test", pipeline);

        var job = orchestrator.createJob("parallel-job", "parallel-test",
            JobPriority.NORMAL, Map.of());

        CompletableFuture<JobOrchestrator.JobExecutionResult> future = orchestrator.startJob("parallel-job");
        JobOrchestrator.JobExecutionResult result = future.get(5, TimeUnit.SECONDS);

        assertThat(result.success()).isTrue();
        assertThat(maxConcurrent.get()).isGreaterThan(1); // Should have concurrent executions
    }

    @Test
    void testConditionalBranching() throws Exception {
        Map<String, String> executedBranch = new ConcurrentHashMap<>();

        Map<java.util.function.Predicate<Map<String, Object>>, Function<Map<String, Object>, Object>> branches = new HashMap<>();
        branches.put(
            ctx -> "A".equals(ctx.get("branch")),
            ctx -> {
                executedBranch.put("executed", "A");
                return "branchA";
            }
        );
        branches.put(
            ctx -> "B".equals(ctx.get("branch")),
            ctx -> {
                executedBranch.put("executed", "B");
                return "branchB";
            }
        );

        var pipeline = JobOrchestrator.pipelineBuilder()
            .name("conditional-test")
            .addConditionalStep("conditional-step",
                ctx -> "default",
                branches)
            .build();

        orchestrator.registerPipeline("conditional-test", pipeline);

        // Test branch A
        var jobA = orchestrator.createJob("cond-job-a", "conditional-test",
            JobPriority.NORMAL, Map.of("branch", "A"));

        CompletableFuture<JobOrchestrator.JobExecutionResult> futureA = orchestrator.startJob("cond-job-a");
        JobOrchestrator.JobExecutionResult resultA = futureA.get(5, TimeUnit.SECONDS);

        assertThat(resultA.success()).isTrue();
        assertThat(executedBranch.get("executed")).isEqualTo("A");

        executedBranch.clear();

        // Test branch B
        var jobB = orchestrator.createJob("cond-job-b", "conditional-test",
            JobPriority.NORMAL, Map.of("branch", "B"));

        CompletableFuture<JobOrchestrator.JobExecutionResult> futureB = orchestrator.startJob("cond-job-b");
        JobOrchestrator.JobExecutionResult resultB = futureB.get(5, TimeUnit.SECONDS);

        assertThat(resultB.success()).isTrue();
        assertThat(executedBranch.get("executed")).isEqualTo("B");
    }

    @Test
    void testStepDependencies() throws Exception {
        List<String> executionOrder = Collections.synchronizedList(new ArrayList<>());

        var step1 = new JobOrchestrator.PipelineStep(
            "step1",
            ctx -> {
                executionOrder.add("step1");
                ctx.put("step1_data", "data1");
                return "result1";
            },
            JobOrchestrator.ExecutionMode.SEQUENTIAL,
            List.of(),
            null,
            null,
            null
        );

        var step2 = new JobOrchestrator.PipelineStep(
            "step2",
            ctx -> {
                executionOrder.add("step2");
                ctx.put("step2_data", "data2");
                return "result2";
            },
            JobOrchestrator.ExecutionMode.SEQUENTIAL,
            List.of(),
            null,
            null,
            null
        );

        var step3 = new JobOrchestrator.PipelineStep(
            "step3",
            ctx -> {
                executionOrder.add("step3");
                // This step depends on step1 and step2
                assertThat(ctx).containsKey("step1_data");
                assertThat(ctx).containsKey("step2_data");
                return "result3";
            },
            JobOrchestrator.ExecutionMode.SEQUENTIAL,
            List.of("step1", "step2"), // Dependencies
            null,
            null,
            null
        );

        var pipeline = new JobOrchestrator.Pipeline("dependency-test",
            Arrays.asList(step1, step2, step3));

        orchestrator.registerPipeline("dependency-test", pipeline);

        var job = orchestrator.createJob("dep-job", "dependency-test",
            JobPriority.NORMAL, Map.of());

        CompletableFuture<JobOrchestrator.JobExecutionResult> future = orchestrator.startJob("dep-job");
        JobOrchestrator.JobExecutionResult result = future.get(5, TimeUnit.SECONDS);

        assertThat(result.success()).isTrue();
        assertThat(executionOrder).contains("step1", "step2", "step3");
    }

    // ==================== CONTEXT AND STATE TESTS ====================

    @Test
    void testContextPassing() throws Exception {
        var pipeline = JobOrchestrator.pipelineBuilder()
            .name("context-test")
            .addStep("step1", ctx -> {
                ctx.put("data", "value1");
                return "result1";
            })
            .addStep("step2", ctx -> {
                String data = (String) ctx.get("data");
                ctx.put("data", data + "_modified");
                return "result2";
            })
            .addStep("step3", ctx -> {
                String data = (String) ctx.get("data");
                assertThat(data).isEqualTo("value1_modified");
                return "result3";
            })
            .build();

        orchestrator.registerPipeline("context-test", pipeline);

        var job = orchestrator.createJob("context-job", "context-test",
            JobPriority.NORMAL, Map.of("initial", "config"));

        CompletableFuture<JobOrchestrator.JobExecutionResult> future = orchestrator.startJob("context-job");
        JobOrchestrator.JobExecutionResult result = future.get(5, TimeUnit.SECONDS);

        assertThat(result.success()).isTrue();
        assertThat(result.context()).containsKey("data");
        assertThat(result.context()).containsKey("initial");
    }

    // ==================== PROGRESS TRACKING TESTS ====================

    @Test
    void testProgressTracking() throws Exception {
        var pipeline = JobOrchestrator.pipelineBuilder()
            .name("progress-test")
            .addStep("step1", ctx -> "result1")
            .addStep("step2", ctx -> "result2")
            .addStep("step3", ctx -> "result3")
            .addStep("step4", ctx -> "result4")
            .build();

        orchestrator.registerPipeline("progress-test", pipeline);

        var job = orchestrator.createJob("progress-job", "progress-test",
            JobPriority.NORMAL, Map.of());

        // Initial progress should be 0
        double initialProgress = orchestrator.getProgress("progress-job");
        assertThat(initialProgress).isEqualTo(0.0);

        CompletableFuture<JobOrchestrator.JobExecutionResult> future = orchestrator.startJob("progress-job");
        JobOrchestrator.JobExecutionResult result = future.get(5, TimeUnit.SECONDS);

        assertThat(result.success()).isTrue();

        // Final progress should be 100
        double finalProgress = orchestrator.getProgress("progress-job");
        assertThat(finalProgress).isEqualTo(100.0);
    }

    // ==================== PRIORITY TESTS ====================

    @Test
    void testJobPriority() {
        var pipeline = createSimplePipeline("priority-test");
        orchestrator.registerPipeline("priority-test", pipeline);

        var lowPriorityJob = orchestrator.createJob("low-job", "priority-test",
            JobPriority.LOW, Map.of());

        var highPriorityJob = orchestrator.createJob("high-job", "priority-test",
            JobPriority.HIGH, Map.of());

        var criticalJob = orchestrator.createJob("critical-job", "priority-test",
            JobPriority.CRITICAL, Map.of());

        assertThat(lowPriorityJob.priority()).isEqualTo(JobPriority.LOW);
        assertThat(highPriorityJob.priority()).isEqualTo(JobPriority.HIGH);
        assertThat(criticalJob.priority()).isEqualTo(JobPriority.CRITICAL);
    }

    // ==================== QUERY TESTS ====================

    @Test
    void testGetJob() {
        var pipeline = createSimplePipeline("get-test");
        orchestrator.registerPipeline("get-test", pipeline);

        orchestrator.createJob("get-job", "get-test", JobPriority.NORMAL, Map.of());

        var job = orchestrator.getJob("get-job");
        assertThat(job).isPresent();
        assertThat(job.get().jobId()).isEqualTo("get-job");
    }

    @Test
    void testGetAllJobs() {
        var pipeline = createSimplePipeline("all-test");
        orchestrator.registerPipeline("all-test", pipeline);

        orchestrator.createJob("job-1", "all-test", JobPriority.NORMAL, Map.of());
        orchestrator.createJob("job-2", "all-test", JobPriority.NORMAL, Map.of());
        orchestrator.createJob("job-3", "all-test", JobPriority.NORMAL, Map.of());

        List<JobOrchestrator.OrchestratedJob> allJobs = orchestrator.getAllJobs();
        assertThat(allJobs).hasSizeGreaterThanOrEqualTo(3);
    }

    @Test
    void testGetJobsByState() {
        var pipeline = createSimplePipeline("state-test");
        orchestrator.registerPipeline("state-test", pipeline);

        orchestrator.createJob("pending-1", "state-test", JobPriority.NORMAL, Map.of());
        orchestrator.createJob("pending-2", "state-test", JobPriority.NORMAL, Map.of());

        List<JobOrchestrator.OrchestratedJob> pendingJobs =
            orchestrator.getJobsByState(JobState.PENDING);

        assertThat(pendingJobs).hasSizeGreaterThanOrEqualTo(2);
    }

    // ==================== STATISTICS TESTS ====================

    @Test
    void testGetStats() {
        var pipeline = createSimplePipeline("stats-test");
        orchestrator.registerPipeline("stats-test", pipeline);

        orchestrator.createJob("stats-job-1", "stats-test", JobPriority.NORMAL, Map.of());
        orchestrator.createJob("stats-job-2", "stats-test", JobPriority.NORMAL, Map.of());

        JobOrchestrator.OrchestratorStats stats = orchestrator.getStats();

        assertThat(stats.totalJobs()).isGreaterThanOrEqualTo(2);
        assertThat(stats.registeredPipelines()).isGreaterThanOrEqualTo(1);
    }

    // ==================== PERFORMANCE TESTS ====================

    @Test
    void testOrchestrate1000Jobs() throws Exception {
        var pipeline = JobOrchestrator.pipelineBuilder()
            .name("perf-pipeline")
            .addStep("step1", ctx -> "result")
            .build();

        orchestrator.registerPipeline("perf-pipeline", pipeline);

        long startTime = System.currentTimeMillis();

        for (int i = 0; i < 1000; i++) {
            orchestrator.createJob("perf-job-" + i, "perf-pipeline",
                JobPriority.NORMAL, Map.of());
        }

        long duration = System.currentTimeMillis() - startTime;
        System.out.println("Created 1000 jobs in " + duration + "ms");

        JobOrchestrator.OrchestratorStats stats = orchestrator.getStats();
        assertThat(stats.totalJobs()).isGreaterThanOrEqualTo(1000);
    }

    @Test
    void testConcurrentJobExecution() throws Exception {
        AtomicInteger completedJobs = new AtomicInteger(0);

        var pipeline = JobOrchestrator.pipelineBuilder()
            .name("concurrent-pipeline")
            .addStep("step1", ctx -> {
                completedJobs.incrementAndGet();
                return "result";
            })
            .build();

        orchestrator.registerPipeline("concurrent-pipeline", pipeline);

        int jobCount = 100;
        List<CompletableFuture<JobOrchestrator.JobExecutionResult>> futures = new ArrayList<>();

        for (int i = 0; i < jobCount; i++) {
            orchestrator.createJob("concurrent-job-" + i, "concurrent-pipeline",
                JobPriority.NORMAL, Map.of());
            futures.add(orchestrator.startJob("concurrent-job-" + i));
        }

        // Wait for all jobs to complete
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
            .get(30, TimeUnit.SECONDS);

        assertThat(completedJobs.get()).isEqualTo(jobCount);
    }

    // ==================== ERROR HANDLING TESTS ====================

    @Test
    void testJobExecutionFailure() throws Exception {
        var pipeline = JobOrchestrator.pipelineBuilder()
            .name("error-pipeline")
            .addStep("step1", ctx -> "success")
            .addStep("step2", ctx -> {
                throw new RuntimeException("Simulated error");
            })
            .addStep("step3", ctx -> "should not execute")
            .build();

        orchestrator.registerPipeline("error-pipeline", pipeline);

        var job = orchestrator.createJob("error-job", "error-pipeline",
            JobPriority.NORMAL, Map.of());

        CompletableFuture<JobOrchestrator.JobExecutionResult> future = orchestrator.startJob("error-job");
        JobOrchestrator.JobExecutionResult result = future.get(5, TimeUnit.SECONDS);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).isNotNull();
    }

    @Test
    void testPipelineNotFound() {
        assertThatThrownBy(() -> orchestrator.createJob(
            "invalid-job",
            "non-existent-pipeline",
            JobPriority.NORMAL,
            Map.of()
        )).isInstanceOf(OrchestrationException.class)
          .hasMessageContaining("Pipeline not found");
    }

    @Test
    void testStartNonExistentJob() {
        CompletableFuture<JobOrchestrator.JobExecutionResult> future =
            orchestrator.startJob("non-existent-job");

        assertThatThrownBy(() -> future.get(5, TimeUnit.SECONDS))
            .hasCauseInstanceOf(OrchestrationException.class);
    }

    // ==================== HELPER METHODS ====================

    private JobOrchestrator.Pipeline createSimplePipeline(String name) {
        return JobOrchestrator.pipelineBuilder()
            .name(name)
            .addStep("step1", ctx -> "result1")
            .build();
    }
}
