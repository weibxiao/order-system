package com.example.ordering.common.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class OutboxReplayServiceTest {

    @Mock OutboxRepository events;
    @Mock OutboxReplayAuditRepository audit;

    @Test
    void auditsAndRequeuesFailedEventWithoutChangingItsIdentityOrPayload() {
        var service = new OutboxReplayService(events, audit);
        var event = failedEvent();
        UUID eventId = event.getId();
        String payload = event.getPayload();
        when(events.findByIdForUpdate(eventId)).thenReturn(Optional.of(event));

        service.replay(eventId, "ops@example.com");

        assertThat(event.getStatus()).isEqualTo(OutboxEvent.Status.NEW);
        assertThat(event.getAttempts()).isZero();
        assertThat(event.getId()).isEqualTo(eventId);
        assertThat(event.getPayload()).isEqualTo(payload);
        assertThat(event.getLastError()).isNull();
        ArgumentCaptor<OutboxReplayAudit> auditEntry = ArgumentCaptor.forClass(OutboxReplayAudit.class);
        verify(audit).save(auditEntry.capture());
        assertThat(auditEntry.getValue().getEventId()).isEqualTo(eventId);
        assertThat(auditEntry.getValue().getRequestedBy()).isEqualTo("ops@example.com");
        assertThat(auditEntry.getValue().getPreviousAttempts()).isEqualTo(1);
        assertThat(auditEntry.getValue().getPreviousError()).isEqualTo("broker unavailable");
    }

    @Test
    void rejectsEventsThatAreNotFailed() {
        var service = new OutboxReplayService(events, audit);
        var event = new OutboxEvent("order.saga.replies", "order-1", "InventoryReserved", "{}");
        when(events.findByIdForUpdate(event.getId())).thenReturn(Optional.of(event));

        assertThatThrownBy(() -> service.replay(event.getId(), "ops@example.com"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not FAILED");
    }

    @Test
    void requiresAnOperatorIdentity() {
        var service = new OutboxReplayService(events, audit);

        assertThatThrownBy(() -> service.replay(UUID.randomUUID(), " "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requested-by");
    }

    private static OutboxEvent failedEvent() {
        var event = new OutboxEvent("order.saga.replies", "order-1", "InventoryReserved", "{\"orderId\":\"1\"}");
        event.markAttemptFailed("broker unavailable", 1, Duration.ofSeconds(1), Duration.ofSeconds(5));
        return event;
    }
}
