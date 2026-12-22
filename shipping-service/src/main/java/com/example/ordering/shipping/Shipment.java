package com.example.ordering.shipping;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "shipment")
public class Shipment {

    public enum Status { CREATED, FAILED }

    @Id
    @Column(name = "order_id")
    private UUID orderId;
    @Column(nullable = false)
    private String address;
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Status status;
    @Column(name = "tracking_number")
    private String trackingNumber;
    @Column(length = 500)
    private String reason;
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected Shipment() {}

    public Shipment(UUID orderId, String address, Status status, String trackingNumber, String reason) {
        this.orderId = orderId;
        this.address = address;
        this.status = status;
        this.trackingNumber = trackingNumber;
        this.reason = reason;
        this.createdAt = Instant.now();
    }

    public UUID getOrderId() { return orderId; }
    public Status getStatus() { return status; }
    public String getTrackingNumber() { return trackingNumber; }
}
