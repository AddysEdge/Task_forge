package com.taskforge.outbox;

import com.taskforge.config.TaskForgeProperties;
import com.taskforge.entity.OutboxEventEntity;
import com.taskforge.kafka.JobEventPublisher;
import com.taskforge.repository.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** How one batch is sent, with Kafka's answers under the test's control. */
@ExtendWith(MockitoExtension.class)
class OutboxPublisherTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;
    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private OutboxPublisher outboxPublisher;

    @BeforeEach
    void setUp() {
        TaskForgeProperties properties = new TaskForgeProperties();
        properties.getOutbox().setPublishTimeout(Duration.ofSeconds(1));
        outboxPublisher = new OutboxPublisher(
                outboxEventRepository, new JobEventPublisher(kafkaTemplate), properties);
    }

    private OutboxEventEntity event(String topic) {
        return new OutboxEventEntity(UUID.randomUUID(), "JOB_SUBMITTED", topic, "{}", Instant.now());
    }

    @Test
    @DisplayName("the whole batch is sent before waiting for the first acknowledgement")
    void sendsTheBatchBeforeWaiting() {
        when(outboxEventRepository.lockPendingBatch(anyInt())).thenReturn(List.of(event("first"), event("second")));
        // The first record is acknowledged only once the second has been sent, so waiting for it
        // too early would time out.
        CompletableFuture<SendResult<String, String>> firstAck = new CompletableFuture<>();
        when(kafkaTemplate.send(eq("first"), anyString(), anyString())).thenReturn(firstAck);
        when(kafkaTemplate.send(eq("second"), anyString(), anyString())).thenAnswer(call -> {
            firstAck.complete(null);
            return CompletableFuture.completedFuture(null);
        });

        assertThat(outboxPublisher.publishPendingBatch()).isEqualTo(2);
    }

    @Test
    @DisplayName("a rejected event stays pending and the rest of the batch is still published")
    void oneRejectedEventDoesNotStopTheBatch() {
        OutboxEventEntity rejected = event("rejected");
        OutboxEventEntity accepted = event("accepted");
        when(outboxEventRepository.lockPendingBatch(anyInt())).thenReturn(List.of(rejected, accepted));
        when(kafkaTemplate.send(eq("rejected"), anyString(), anyString())).thenThrow(new KafkaException("no such topic"));
        when(kafkaTemplate.send(eq("accepted"), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        assertThat(outboxPublisher.publishPendingBatch()).isEqualTo(1);

        verify(outboxEventRepository).recordPublishFailure(eq(rejected.getId()), anyString());
        verify(outboxEventRepository, never()).markPublished(eq(rejected.getId()), any());
        verify(outboxEventRepository).markPublished(eq(accepted.getId()), any());
    }
}
