package com.example.ordering.common.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/** Durable audit entry for an operator-requested outbox replay. */
@Entity
@Table(name = "outbox_replay_audit")
public class OutboxReplayAudit {

    @Id
    private UUID id;

    @Column(name = "event_id", nullable = false)
    private UUID eventId;

    @Column(name = "requested_by", nullable = false, length = 128)
    private String requestedBy;

    @Column(name = "requested_at", nullable = false)
    private Instant requestedAt;

    @Column(name = "previous_attempts", nullable = false)
    private int previousAttempts;

    @Column(name = "previous_error", length = 1000)
    private String previousError;

    protected OutboxReplayAudit() {}

    public OutboxReplayAudit(UUID eventId, String requestedBy, int previousAttempts, String previousError) {
        this.id = UUID.randomUUID();
        this.eventId = eventId;
        this.requestedBy = requestedBy;
        this.requestedAt = Instant.now();
        this.previousAttempts = previousAttempts;
        this.previousError = previousError == null ? null : previousError.substring(0, Math.min(previousError.length(), 1000));
    }

    public UUID getEventId() { return eventId; }
    public String getRequestedBy() { return requestedBy; }
    public Instant getRequestedAt() { return requestedAt; }
    public int getPreviousAttempts() { return previousAttempts; }
    public String getPreviousError() { return previousError; }
}
