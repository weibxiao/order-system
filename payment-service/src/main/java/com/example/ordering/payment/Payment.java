package com.example.ordering.payment;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payment")
public class Payment {

    public enum Status { COMPLETED, FAILED, REFUNDED }

    @Id
    @Column(name = "order_id")
    private UUID orderId;
    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Status status;
    private String reference;
    @Column(length = 500)
    private String reason;
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected Payment() {}

    public Payment(UUID orderId, BigDecimal amount, Status status, String reference, String reason) {
        this.orderId = orderId;
        this.amount = amount;
        this.status = status;
        this.reference = reference;
        this.reason = reason;
        this.createdAt = Instant.now();
    }

    public void markRefunded() { this.status = Status.REFUNDED; }
    public UUID getOrderId() { return orderId; }
    public Status getStatus() { return status; }
    public String getReference() { return reference; }
}
