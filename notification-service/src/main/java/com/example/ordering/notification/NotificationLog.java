package com.example.ordering.notification;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "notification_log")
public class NotificationLog {

    @Id
    private UUID id;
    @Column(name = "order_id", nullable = false)
    private UUID orderId;
    @Column(nullable = false)
    private String recipient;
    @Column(nullable = false)
    private String subject;
    @Column(name = "sent_at", nullable = false)
    private Instant sentAt;

    protected NotificationLog() {}

    public NotificationLog(UUID orderId, String recipient, String subject) {
        this.id = UUID.randomUUID();
        this.orderId = orderId;
        this.recipient = recipient;
        this.subject = subject;
        this.sentAt = Instant.now();
    }

    public UUID getId() { return id; }
    public UUID getOrderId() { return orderId; }
}
