package com.taskforge.kafka;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Thin wrapper over {@link KafkaTemplate}.
 *
 * <p>The outbox publisher needs to know whether the broker actually accepted a record before
 * it may mark the event published. Sending and waiting are separate steps so that it can hand
 * over a whole batch first and then wait for all the acknowledgements together. Both are called
 * from the outbox polling thread, never from a request thread or a Kafka consumer thread.
 */
@Component
public class JobEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public JobEventPublisher(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Hands a record to the producer without waiting for the broker.
     *
     * @param key partition key; always the job id, so every event for one job keeps its order
     * @return completes when the broker acknowledges the record, or fails if it is rejected
     */
    public CompletableFuture<?> send(String topic, String key, String payload) {
        try {
            return kafkaTemplate.send(topic, key, payload);
        } catch (RuntimeException e) {
            // Some problems, such as an invalid topic name, are thrown straight away. Returning them
            // the same way as a broker error keeps one bad event from stopping the rest of the batch.
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Waits until the broker has acknowledged a record.
     *
     * @throws KafkaPublishException if the record was rejected or not acknowledged in time
     */
    public void awaitAcknowledgement(CompletableFuture<?> sent, String topic, Duration timeout) {
        try {
            sent.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaPublishException("Interrupted while publishing to " + topic, e);
        } catch (ExecutionException | TimeoutException e) {
            throw new KafkaPublishException("Failed to publish to " + topic, e);
        }
    }

    public static class KafkaPublishException extends RuntimeException {
        public KafkaPublishException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
