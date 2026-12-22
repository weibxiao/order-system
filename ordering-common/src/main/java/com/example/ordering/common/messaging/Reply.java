package com.example.ordering.common.messaging;

/** Replies from saga participants. Sealed so the orchestrator's switch is checked for exhaustiveness. */
public sealed interface Reply extends Message
        permits Replies.InventoryReserved, Replies.InventoryRejected,
                Replies.PaymentCompleted, Replies.PaymentFailed,
                Replies.ShipmentCreated, Replies.ShipmentFailed {
}
