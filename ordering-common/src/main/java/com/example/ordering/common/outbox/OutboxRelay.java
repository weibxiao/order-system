package com.example.ordering.common.outbox;

import com.example.ordering.common.messaging.MessageCodec;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Polling publisher. Reads pending outbox rows (row-locked), sends them to Kafka and marks them SENT.
 * Delivery is at-least-once (a crash between send and commit re-sends), so consumers de-duplicate on messageId.
 * A circuit breaker protects the Kafka call: while the broker is down the relay stops hammering it and does not
 * burn the per-event retry budget.
 */
@Component
@ConditionalOnProperty(name = "outbox.relay.enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository repository;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;
    private final CircuitBreaker circuitBreaker;

    private final int batchSize;
    private final int maxAttempts;
    private final Duration baseBackoff;
    private final Duration maxBackoff;
    private final long sendTimeoutMs;
    private final Duration retention;
    private final AtomicBoolean relayRunning = new AtomicBoolean();

    public OutboxRelay(OutboxRepository repository,
                       KafkaTemplate<String, String> kafka,
                       PlatformTransactionManager txManager,
                       CircuitBreakerRegistry circuitBreakers,
                       @Value("${outbox.relay.batch-size:50}") int batchSize,
                       @Value("${outbox.relay.max-attempts:10}") int maxAttempts,
                       @Value("${outbox.relay.base-backoff-ms:1000}") long baseBackoffMs,
                       @Value("${outbox.relay.max-backoff-ms:60000}") long maxBackoffMs,
                       @Value("${outbox.relay.send-timeout-ms:5000}") long sendTimeoutMs,
                       @Value("${outbox.relay.retention-hours:24}") long retentionHours) {
        this.repository = repository;
        this.kafka = kafka;
        this.tx = new TransactionTemplate(txManager);
        this.circuitBreaker = circuitBreakers.circuitBreaker("outboxKafka");
        this.batchSize = batchSize;
        this.maxAttempts = maxAttempts;
        this.baseBackoff = Duration.ofMillis(baseBackoffMs);
        this.maxBackoff = Duration.ofMillis(maxBackoffMs);
        this.sendTimeoutMs = sendTimeoutMs;
        this.retention = Duration.ofHours(retentionHours);
    }

    @Scheduled(fixedDelayString = "${outbox.relay.poll-interval-ms:500}")
    public void publishPending() {
        if (!relayRunning.compareAndSet(false, true)) {
            log.debug("Skipping outbox relay tick because the previous batch is still running");
            return;
        }

        Thread.ofVirtual().name("outbox-relay").start(() -> {
            try {
                tx.executeWithoutResult(status -> publishBatch());
            } catch (RuntimeException e) {
                log.error("Outbox relay run failed", e);
            } finally {
                relayRunning.set(false);
            }
        });
    }

    private void publishBatch() {
        List<OutboxEvent> batch = repository.lockNextBatch(Instant.now(), batchSize);
        List<PendingSend> pending = new ArrayList<>();
        for (OutboxEvent event : batch) {
            try {
                pending.add(new PendingSend(event, send(event)));
            } catch (CallNotPermittedException open) {
                log.warn("Kafka circuit breaker is open; pausing outbox relay");
                break; // settle sends already started; leave the rest untouched
            } catch (RuntimeException failure) {
                markFailed(event, failure);
            }
        }

        // All sends are in flight before waiting, allowing Kafka's producer to batch requests.
        CompletableFuture<?> allSends = CompletableFuture.allOf(
                pending.stream().map(PendingSend::future).toArray(CompletableFuture[]::new));
        try {
            allSends.get(sendTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (ExecutionException | TimeoutException ignored) {
            // Inspect each result below so one failed/slow send does not hide successful sends.
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for Kafka batch", interrupted);
        }

        for (PendingSend send : pending) {
            if (!send.future().isDone()) {
                markFailed(send.event(), new TimeoutException("Kafka send timed out after " + sendTimeoutMs + " ms"));
                continue;
            }
            try {
                send.future().get();
                send.event().markSent();
                log.debug("Published {} {} to {}", send.event().getMessageType(),
                        send.event().getId(), send.event().getTopic());
            } catch (ExecutionException | CompletionException failure) {
                markFailed(send.event(), failure.getCause() == null ? failure : failure.getCause());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while collecting Kafka batch results", interrupted);
            } catch (RuntimeException failure) {
                markFailed(send.event(), failure);
            }
        }
    }

    private CompletableFuture<SendResult<String, String>> send(OutboxEvent event) {
        List<Header> headers = List.of(
                new RecordHeader(MessageCodec.HEADER_MESSAGE_ID, event.getId().toString().getBytes(StandardCharsets.UTF_8)),
                new RecordHeader(MessageCodec.HEADER_MESSAGE_TYPE, event.getMessageType().getBytes(StandardCharsets.UTF_8)));
        ProducerRecord<String, String> record =
                new ProducerRecord<>(event.getTopic(), null, event.getMessageKey(), event.getPayload(), headers);
        return circuitBreaker.executeCompletionStage(() -> kafka.send(record)).toCompletableFuture();
    }

    private void markFailed(OutboxEvent event, Throwable failure) {
        event.markAttemptFailed(failure.toString(), maxAttempts, baseBackoff, maxBackoff);
        if (event.getStatus() == OutboxEvent.Status.FAILED) {
            log.error("Outbox event {} ({}) for topic {} entered FAILED after {} attempts; "
                            + "operator review or replay is required",
                    event.getId(), event.getMessageType(), event.getTopic(), event.getAttempts(), failure);
        } else {
            log.warn("Publishing outbox event {} failed (attempt {}): {}", event.getId(),
                    event.getAttempts(), failure.toString());
        }
    }

    private record PendingSend(OutboxEvent event, CompletableFuture<SendResult<String, String>> future) {}

    /** Housekeeping: drop rows that were published long ago. */
    @Scheduled(cron = "${outbox.relay.cleanup-cron:0 0 * * * *}")
    public void cleanup() {
        try {
            Instant cutoff = Instant.now().minus(retention);
            Long deleted = tx.execute(s -> repository.deleteByStatusAndSentAtBefore(OutboxEvent.Status.SENT, cutoff));
            if (deleted != null && deleted > 0) {
                log.info("Removed {} published outbox rows", deleted);
            }
        } catch (RuntimeException e) {
            log.warn("Outbox cleanup failed", e);
        }
    }
}
