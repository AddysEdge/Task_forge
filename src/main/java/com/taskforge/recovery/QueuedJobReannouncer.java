package com.taskforge.recovery;

import com.taskforge.cache.JobCache;
import com.taskforge.config.TaskForgeProperties;
import com.taskforge.entity.JobEntity;
import com.taskforge.kafka.JobEvent;
import com.taskforge.outbox.OutboxWriter;
import com.taskforge.repository.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Announces a job again when it has been QUEUED for too long.
 *
 * <p>A worker acknowledges a Kafka message as soon as the job is in its in-memory queue. If the
 * worker dies before claiming the job, Kafka will not deliver the message again, and the job
 * holds no lease for {@link JobRecoveryService} to notice. The row in PostgreSQL is all that is
 * left, so this scan looks there.
 *
 * <p>It cannot tell a lost message from a long backlog, and it does not need to. An extra
 * announcement is harmless, because only one worker can win the claim.
 */
@Service
public class QueuedJobReannouncer {

    private static final Logger log = LoggerFactory.getLogger(QueuedJobReannouncer.class);

    private final JobRepository jobRepository;
    private final OutboxWriter outboxWriter;
    private final JobCache jobCache;
    private final TaskForgeProperties properties;

    public QueuedJobReannouncer(JobRepository jobRepository,
                                OutboxWriter outboxWriter,
                                JobCache jobCache,
                                TaskForgeProperties properties) {
        this.jobRepository = jobRepository;
        this.outboxWriter = outboxWriter;
        this.jobCache = jobCache;
        this.properties = properties;
    }

    /**
     * Runs one pass. The new event goes through the outbox in the same transaction as the
     * timestamp change, like every other announcement.
     *
     * @return how many jobs were announced again
     */
    @Transactional
    public int reannounceStaleJobs() {
        Instant now = Instant.now();
        Instant queuedBefore = now.minus(properties.getRecovery().getQueuedTimeout());
        List<UUID> stale = jobRepository.lockStaleQueuedJobs(queuedBefore, properties.getRecovery().getBatchSize());

        int announced = 0;
        for (UUID jobId : stale) {
            JobEntity job = jobRepository.findById(jobId).orElse(null);
            if (job == null || jobRepository.touchQueued(jobId, now) == 0) {
                continue;
            }

            jobCache.invalidate(jobId);
            outboxWriter.append(
                    properties.getTopics().getJobs(),
                    JobEvent.submitted(jobId, job.getJobType(), job.currentAttempt()));

            log.warn("Job announced again jobId={} attempt={} queuedSince={}",
                    jobId, job.currentAttempt(), job.getUpdatedAt());
            announced++;
        }
        return announced;
    }
}
