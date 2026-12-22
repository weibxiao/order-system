package com.example.ordering.common.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/** A message that must be published to Kafka. Written in the same DB transaction as the business change. */
@Entity
@Table(name = "outbox_event")
public class OutboxEvent {

    public enum Status { NEW, SENT, FAILED }

    @Id
    private UUID id;
    @Column(nullable = false)
    private String topic;
    @Column(name = "message_key", nullable = false)
    private String messageKey;
    @Column(name = "message_type", nullable = false)
    private String messageType;
    @Column(nullable = false, columnDefinition = "text")
    private String payload;
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Status status;
    private int attempts;
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
    @Column(name = "next_attempt_at", nullable = false)
    private Instant nextAttemptAt;
    @Column(name = "sent_at")
    private Instant sentAt;
    @Column(name = "last_error", length = 1000)
    private String lastError;

    protected OutboxEvent() {}

    public OutboxEvent(String topic, String messageKey, String messageType, String payload) {
        this.id = UUID.randomUUID();
        this.topic = topic;
        this.messageKey = messageKey;
        this.messageType = messageType;
        this.payload = payload;
        this.status = Status.NEW;
        this.createdAt = Instant.now();
        this.nextAttemptAt = this.createdAt;
    }

    public void markSent() {
        this.status = Status.SENT;
        this.sentAt = Instant.now();
        this.lastError = null;
    }

    /** Re-queue a permanently failed event without changing its identity or payload. */
    public void requeueForReplay() {
        if (this.status != Status.FAILED) {
            throw new IllegalStateException("Only FAILED outbox events can be replayed");
        }
        this.status = Status.NEW;
        this.attempts = 0;
        this.nextAttemptAt = Instant.now();
        this.sentAt = null;
        this.lastError = null;
    }

    /** Exponential back-off; after maxAttempts the event is parked as FAILED for manual attention. */
    public void markAttemptFailed(String error, int maxAttempts, Duration baseBackoff, Duration maxBackoff) {
        this.attempts++;
        this.lastError = error == null ? null : error.substring(0, Math.min(error.length(), 1000));
        if (attempts >= maxAttempts) {
            this.status = Status.FAILED;
            return;
        }
        long millis = Math.min(maxBackoff.toMillis(), baseBackoff.toMillis() * (1L << Math.min(attempts, 20)));
        this.nextAttemptAt = Instant.now().plusMillis(millis);
    }

    public UUID getId() { return id; }
    public String getTopic() { return topic; }
    public String getMessageKey() { return messageKey; }
    public String getMessageType() { return messageType; }
    public String getPayload() { return payload; }
    public Status getStatus() { return status; }
    public int getAttempts() { return attempts; }
    public Instant getSentAt() { return sentAt; }
    public String getLastError() { return lastError; }
}
