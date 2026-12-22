package com.example.ordering.common.messaging;

import java.util.List;

/** Kafka topic names. Every topic also gets a "<name>.DLT" dead-letter topic. */
public final class Topics {
    public static final String INVENTORY_COMMANDS = "inventory.commands";
    public static final String PAYMENT_COMMANDS = "payment.commands";
    public static final String SHIPPING_COMMANDS = "shipping.commands";
    public static final String NOTIFICATION_COMMANDS = "notification.commands";
    /** All saga participants reply to this single topic; the orchestrator (order-service) consumes it. */
    public static final String SAGA_REPLIES = "order.saga.replies";

    public static final List<String> ALL = List.of(
            INVENTORY_COMMANDS, PAYMENT_COMMANDS, SHIPPING_COMMANDS, NOTIFICATION_COMMANDS, SAGA_REPLIES);

    private Topics() {}
}
