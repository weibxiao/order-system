package com.example.ordering.common.messaging;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/** Commands sent by the saga orchestrator to participants. */
public final class Commands {
    private Commands() {}

    public record OrderLine(String sku, int quantity, BigDecimal unitPrice) {}

    public record ReserveInventory(UUID orderId, List<OrderLine> lines) implements Message {}

    /** Compensation for {@link ReserveInventory}. */
    public record ReleaseInventory(UUID orderId) implements Message {}

    public record ProcessPayment(UUID orderId, String customerId, BigDecimal amount) implements Message {}

    /** Compensation for {@link ProcessPayment}. */
    public record RefundPayment(UUID orderId) implements Message {}

    public record CreateShipment(UUID orderId, String address, List<OrderLine> lines) implements Message {}

    public record SendNotification(UUID orderId, String to, String subject, String body) implements Message {}
}
