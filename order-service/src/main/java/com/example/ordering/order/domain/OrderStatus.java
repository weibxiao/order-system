package com.example.ordering.order.domain;

/** Saga state of an order. CANCELLED is reached only after compensations have been scheduled. */
public enum OrderStatus {
    CREATED,             // waiting for inventory
    INVENTORY_RESERVED,  // waiting for payment
    PAID,                // waiting for shipment
    COMPLETED,
    CANCELLED
}
