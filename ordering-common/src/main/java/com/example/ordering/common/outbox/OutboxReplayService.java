package com.example.ordering.common.outbox;

import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxReplayService {

    private final OutboxRepository events;
    private final OutboxReplayAuditRepository audit;

    public OutboxReplayService(OutboxRepository events, OutboxReplayAuditRepository audit) {
        this.events = events;
        this.audit = audit;
    }

    /** Audit and re-queue a failed event atomically; event id and payload remain unchanged. */
    @Transactional
    public void replay(UUID eventId, String requestedBy) {
        if (requestedBy == null || requestedBy.isBlank()) {
            throw new IllegalArgumentException("A non-blank outbox.replay.requested-by value is required");
        }
        var event = events.findByIdForUpdate(eventId)
                .orElseThrow(() -> new IllegalArgumentException("Outbox event not found: " + eventId));
        if (event.getStatus() != OutboxEvent.Status.FAILED) {
            throw new IllegalStateException("Outbox event " + eventId + " is " + event.getStatus() + ", not FAILED");
        }

        audit.save(new OutboxReplayAudit(eventId, requestedBy.trim(), event.getAttempts(), event.getLastError()));
        event.requeueForReplay();
    }
}
