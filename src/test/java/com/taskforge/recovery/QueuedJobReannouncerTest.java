package com.taskforge.recovery;

import com.taskforge.cache.JobCache;
import com.taskforge.config.TaskForgeProperties;
import com.taskforge.entity.JobEntity;
import com.taskforge.kafka.JobEvent;
import com.taskforge.outbox.OutboxWriter;
import com.taskforge.repository.JobRepository;
import com.taskforge.support.JobFixtures;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class QueuedJobReannouncerTest {

    @Mock
    private JobRepository jobRepository;
    @Mock
    private OutboxWriter outboxWriter;
    @Mock
    private JobCache jobCache;

    private final TaskForgeProperties properties = new TaskForgeProperties();
    private QueuedJobReannouncer reannouncer;

    @BeforeEach
    void setUp() {
        reannouncer = new QueuedJobReannouncer(jobRepository, outboxWriter, jobCache, properties);
    }

    @Test
    @DisplayName("a job stuck in QUEUED is announced on the jobs topic again")
    void announcesAStaleJobAgain() {
        JobEntity job = JobFixtures.queuedDelay();
        when(jobRepository.lockStaleQueuedJobs(any(), anyInt())).thenReturn(List.of(job.getId()));
        when(jobRepository.findById(job.getId())).thenReturn(Optional.of(job));
        when(jobRepository.touchQueued(eq(job.getId()), any())).thenReturn(1);

        assertThat(reannouncer.reannounceStaleJobs()).isEqualTo(1);

        ArgumentCaptor<JobEvent> event = ArgumentCaptor.forClass(JobEvent.class);
        verify(outboxWriter).append(eq(properties.getTopics().getJobs()), event.capture());
        assertThat(event.getValue().jobId()).isEqualTo(job.getId());
        verify(jobCache).invalidate(job.getId());
    }

    @Test
    @DisplayName("a job that left QUEUED in the meantime is not announced")
    void skipsAJobThatIsNoLongerQueued() {
        JobEntity job = JobFixtures.queuedDelay();
        when(jobRepository.lockStaleQueuedJobs(any(), anyInt())).thenReturn(List.of(job.getId()));
        when(jobRepository.findById(job.getId())).thenReturn(Optional.of(job));
        when(jobRepository.touchQueued(eq(job.getId()), any())).thenReturn(0);

        assertThat(reannouncer.reannounceStaleJobs()).isZero();

        verifyNoInteractions(outboxWriter, jobCache);
    }
}
