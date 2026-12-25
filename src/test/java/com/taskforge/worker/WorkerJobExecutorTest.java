package com.taskforge.worker;

import com.taskforge.config.TaskForgeProperties;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** What happens when jobs arrive faster than the pool can run them. */
class WorkerJobExecutorTest {

    @Test
    @DisplayName("a full queue makes the submitter wait instead of dropping the job")
    void blocksTheSubmitterUntilThereIsRoom() throws InterruptedException {
        TaskForgeProperties properties = new TaskForgeProperties();
        properties.getWorker().setThreadCount(1);
        properties.getWorker().setQueueCapacity(1);
        WorkerJobExecutor executor = new WorkerJobExecutor(properties);

        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger finished = new AtomicInteger();
        Runnable job = () -> {
            try {
                release.await();
                finished.incrementAndGet();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };

        try {
            executor.submit(job); // occupies the only thread
            executor.submit(job); // fills the queue

            // Stands in for the Kafka listener thread, which is the one that has to wait.
            Thread submitter = new Thread(() -> executor.submit(job));
            submitter.start();
            Awaitility.await("the third submission to block")
                    .atMost(Duration.ofSeconds(5))
                    .until(() -> submitter.getState() == Thread.State.WAITING);
            assertThat(executor.queuedCount()).isEqualTo(1);

            release.countDown();
            submitter.join(5_000);
            assertThat(submitter.isAlive()).isFalse();
            Awaitility.await("all three jobs to run")
                    .atMost(Duration.ofSeconds(5))
                    .until(() -> finished.get() == 3);
        } finally {
            release.countDown();
            executor.shutdown();
        }
    }
}
