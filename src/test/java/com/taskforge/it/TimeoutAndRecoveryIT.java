package com.taskforge.it;

import com.taskforge.cache.WorkerHeartbeatStore;
import com.taskforge.dto.JobResponse;
import com.taskforge.entity.JobEntity;
import com.taskforge.execution.JobExecutionContext;
import com.taskforge.execution.StopReason;
import com.taskforge.model.JobStatus;
import com.taskforge.model.JobType;
import com.taskforge.model.WorkerHeartbeat;
import com.taskforge.recovery.JobRecoveryService;
import com.taskforge.support.AbstractIntegrationTest;
import com.taskforge.support.JobFixtures;
import com.taskforge.worker.RunningJobRegistry;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/** Timeouts, lease expiry, stale-worker detection and abandoned-job recovery. */
class TimeoutAndRecoveryIT extends AbstractIntegrationTest {

    @Autowired
    private JobRecoveryService jobRecoveryService;

    @Autowired
    private WorkerHeartbeatStore heartbeatStore;

    @Autowired
    private RunningJobRegistry runningJobRegistry;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    @DisplayName("a job that outlives its timeout is stopped and follows the dead-letter path")
    void enforcesJobTimeouts() {
        // A 60s sleep with a 2s timeout and no retries: the only possible ending is
        // TIMED_OUT followed immediately by DEAD_LETTERED.
        JobResponse submitted = submitSuccessfully(
                newRequest(JobType.DELAY, "{\"durationMs\": 60000}", 0, 2));

        awaitStatus(submitted.id(), JobStatus.DEAD_LETTERED, Duration.ofSeconds(60));

        JobEntity job = reload(submitted.id());
        assertThat(job.getErrorMessage()).containsIgnoringCase("timeout");
        assertThat(job.getLeaseExpiresAt()).isNull();
        assertThat(Duration.between(job.getStartedAt(), job.getCompletedAt()))
                .as("it must have been stopped near its deadline, not after the full 60s")
                .isLessThan(Duration.ofSeconds(30));
    }

    @Test
    @DisplayName("a timed-out job is retried when it still has budget")
    void retriesAfterATimeoutWhenBudgetRemains() {
        JobResponse submitted = submitSuccessfully(
                newRequest(JobType.DELAY, "{\"durationMs\": 60000}", 2, 2));

        // It will time out, retry, time out again, and finally exhaust its budget.
        awaitStatus(submitted.id(), JobStatus.DEAD_LETTERED, Duration.ofSeconds(90));

        JobEntity job = reload(submitted.id());
        assertThat(job.getRetryCount())
                .as("timeouts consume the retry budget like any other transient failure")
                .isEqualTo(2);
    }

    @Test
    @DisplayName("a RUNNING job whose worker vanished is reclaimed and dead-lettered")
    void recoversAJobAbandonedByADeadWorker() {
        Instant now = Instant.now();
        // A worker that never existed: no heartbeat key, and a lease that lapsed a minute ago.
        JobEntity abandoned = jobRepository.saveAndFlush(JobEntity.builder()
                .idempotencyKey("abandoned-" + java.util.UUID.randomUUID())
                .jobType(JobType.DELAY)
                .payload("{\"durationMs\":1000}")
                .status(JobStatus.RUNNING)
                .maxRetries(0)
                .timeoutSeconds(3600)
                .workerId("ghost-worker")
                .startedAt(now.minusSeconds(120))
                .leaseExpiresAt(now.minusSeconds(60))
                .build());

        assertThat(heartbeatStore.isAlive("ghost-worker")).isFalse();

        int recovered = jobRecoveryService.recoverAbandonedJobs();

        assertThat(recovered).isGreaterThanOrEqualTo(1);
        JobEntity result = reload(abandoned.getId());
        assertThat(result.getStatus()).isEqualTo(JobStatus.DEAD_LETTERED);
        assertThat(result.getErrorMessage()).contains("ghost-worker");
        assertThat(result.getErrorMessage()).containsIgnoringCase("lease expired");
    }

    @Test
    @DisplayName("an abandoned job with retry budget goes back into the queue and runs again")
    void recoveredJobsAreRetriedAndEventuallyExecute() {
        Instant now = Instant.now();
        JobEntity abandoned = jobRepository.saveAndFlush(JobEntity.builder()
                .idempotencyKey("recovered-" + java.util.UUID.randomUUID())
                .jobType(JobType.DELAY)
                .payload("{\"durationMs\":100}")
                .status(JobStatus.RUNNING)
                .maxRetries(3)
                .timeoutSeconds(3600)
                .workerId("ghost-worker-2")
                .startedAt(now.minusSeconds(120))
                .leaseExpiresAt(now.minusSeconds(60))
                .build());

        jobRecoveryService.recoverAbandonedJobs();

        // Recovery hands it to the retry scheduler, which re-queues and re-announces it;
        // a live worker then picks it up and finishes it.
        awaitStatus(abandoned.getId(), JobStatus.COMPLETED, Duration.ofSeconds(60));

        JobEntity completed = reload(abandoned.getId());
        assertThat(completed.getRetryCount()).isEqualTo(1);
        assertThat(completed.getWorkerId()).isNotEqualTo("ghost-worker-2");
    }

    @Test
    @DisplayName("a QUEUED job whose message died with a worker is announced again and runs")
    void recoversAQueuedJobWhoseMessageWasLost() {
        // Nothing was written to the outbox for this row, so no worker has heard of it. That is
        // the state a crash leaves behind when the job was only in the worker's memory.
        JobEntity stranded = jobRepository.saveAndFlush(JobEntity.builder()
                .idempotencyKey("stranded-" + java.util.UUID.randomUUID())
                .jobType(JobType.DELAY)
                .payload("{\"durationMs\":100}")
                .maxRetries(3)
                .timeoutSeconds(60)
                .updatedAt(Instant.now().minus(Duration.ofMinutes(10)))
                .build());

        awaitStatus(stranded.getId(), JobStatus.COMPLETED, Duration.ofSeconds(60));

        assertThat(reload(stranded.getId()).getRetryCount())
                .as("the job never started, so no attempt was used up")
                .isZero();
    }

    @Test
    @DisplayName("a worker that loses its lease mid-job stops and leaves the job to the new owner")
    void stopsWorkingOnAJobAnotherWorkerNowOwns() {
        JobResponse submitted = submitSuccessfully(
                newRequest(JobType.DELAY, "{\"durationMs\": 60000}", 0, 3600));
        JobExecutionContext execution = Awaitility.await("this worker to start the job")
                .atMost(Duration.ofSeconds(30))
                .until(() -> runningJobRegistry.find(submitted.id()).orElse(null), Objects::nonNull);

        // What the row looks like once recovery has taken the job away and another worker has
        // claimed it, while the first worker is still running the handler.
        jdbcTemplate.update("""
                UPDATE jobs
                   SET worker_id = 'new-owner', lease_expires_at = now() + interval '1 hour'
                 WHERE id = ?
                """, submitted.id());

        // The next lease renewal matches no row, which stops the handler long before its 60 s are up.
        Awaitility.await("this worker to let go of the job")
                .atMost(Duration.ofSeconds(20))
                .until(() -> runningJobRegistry.find(submitted.id()).isEmpty());
        assertThat(execution.stopReason()).isEqualTo(StopReason.LEASE_LOST);

        JobEntity job = reload(submitted.id());
        assertThat(job.getStatus())
                .as("the old worker must not write any outcome for a job it no longer owns")
                .isEqualTo(JobStatus.RUNNING);
        assertThat(job.getWorkerId()).isEqualTo("new-owner");
        assertThat(job.getCompletedAt()).isNull();
    }

    @Test
    @DisplayName("a job whose lease is still valid is left strictly alone")
    void doesNotTouchJobsWithAValidLease() {
        Instant now = Instant.now();
        JobEntity healthy = jobRepository.saveAndFlush(JobFixtures.running(
                "healthy-worker", now.minusSeconds(5), now.plusSeconds(600), 3600));

        jobRecoveryService.recoverAbandonedJobs();

        assertThat(reload(healthy.getId()).getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(reload(healthy.getId()).getWorkerId()).isEqualTo("healthy-worker");
    }

    @Test
    @DisplayName("a worker becomes stale when its heartbeat key expires")
    void heartbeatsExpireAndMarkWorkersStale() {
        String workerId = "ttl-worker-" + java.util.UUID.randomUUID();
        heartbeatStore.publish(
                new WorkerHeartbeat(workerId, Instant.now(), Instant.now(), "UP", 0, 4),
                Duration.ofSeconds(2));

        assertThat(heartbeatStore.isAlive(workerId)).isTrue();
        assertThat(heartbeatStore.find(workerId)).isPresent();

        Awaitility.await("heartbeat key to expire")
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(heartbeatStore.isAlive(workerId)).isFalse());
    }

    @Test
    @DisplayName("the live worker in this process publishes a heartbeat others can see")
    void liveWorkersAreDiscoverable() {
        Awaitility.await("this process to register a heartbeat")
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(250))
                .untilAsserted(() -> assertThat(heartbeatStore.listWorkers()).isNotEmpty());

        assertThat(heartbeatStore.listWorkers())
                .allSatisfy(worker -> {
                    assertThat(worker.workerId()).isNotBlank();
                    assertThat(worker.status()).isEqualTo("UP");
                });
    }
}
