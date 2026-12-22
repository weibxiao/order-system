package com.example.ordering.common.messaging;

import java.util.UUID;

public final class Replies {
    private Replies() {}

    public record InventoryReserved(UUID orderId) implements Reply {}

    public record InventoryRejected(UUID orderId, String reason) implements Reply {}

    public record PaymentCompleted(UUID orderId, String paymentReference) implements Reply {}

    public record PaymentFailed(UUID orderId, String reason) implements Reply {}

    public record ShipmentCreated(UUID orderId, String trackingNumber) implements Reply {}

    public record ShipmentFailed(UUID orderId, String reason) implements Reply {}
}
