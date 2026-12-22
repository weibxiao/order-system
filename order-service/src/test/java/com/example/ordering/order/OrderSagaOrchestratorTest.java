package com.example.ordering.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.ordering.common.inbox.IdempotencyService;
import com.example.ordering.common.messaging.Commands;
import com.example.ordering.common.messaging.Replies;
import com.example.ordering.common.messaging.Topics;
import com.example.ordering.common.outbox.OutboxService;
import com.example.ordering.order.domain.LineItem;
import com.example.ordering.order.domain.Order;
import com.example.ordering.order.domain.OrderRepository;
import com.example.ordering.order.domain.OrderStatus;
import com.example.ordering.order.saga.OrderSagaOrchestrator;
import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OrderSagaOrchestratorTest {

    OrderRepository orders = mock(OrderRepository.class);
    OutboxService outbox = mock(OutboxService.class);
    IdempotencyService idempotency = mock(IdempotencyService.class);
    OrderSagaOrchestrator saga = new OrderSagaOrchestrator(orders, outbox, idempotency);
    Order order = new Order("c1", "c1@example.com", "1 Main St", List.of(new LineItem("SKU-1", 2, new BigDecimal("10.00"))));

    @BeforeEach
    void setUp() {
        when(idempotency.firstTime(any())).thenReturn(true);
        when(orders.findById(order.getId())).thenReturn(Optional.of(order));
    }

    @Test
    void happyPathAdvancesAndCompletes() {
        saga.handle("m1", new Replies.InventoryReserved(order.getId()));
        assertEquals(OrderStatus.INVENTORY_RESERVED, order.getStatus());
        verify(outbox).enqueue(eq(Topics.PAYMENT_COMMANDS), any(Commands.ProcessPayment.class));

        saga.handle("m2", new Replies.PaymentCompleted(order.getId(), "pay-1"));
        assertEquals(OrderStatus.PAID, order.getStatus());
        verify(outbox).enqueue(eq(Topics.SHIPPING_COMMANDS), any(Commands.CreateShipment.class));

        saga.handle("m3", new Replies.ShipmentCreated(order.getId(), "TRK-1"));
        assertEquals(OrderStatus.COMPLETED, order.getStatus());
        assertEquals("TRK-1", order.getTrackingNumber());
    }

    @Test
    void shipmentFailureRefundsAndReleasesInventory() {
        saga.handle("m1", new Replies.InventoryReserved(order.getId()));
        saga.handle("m2", new Replies.PaymentCompleted(order.getId(), "pay-1"));

        saga.handle("m3", new Replies.ShipmentFailed(order.getId(), "carrier down"));

        assertEquals(OrderStatus.CANCELLED, order.getStatus());
        verify(outbox).enqueue(eq(Topics.PAYMENT_COMMANDS), any(Commands.RefundPayment.class));
        verify(outbox).enqueue(eq(Topics.INVENTORY_COMMANDS), any(Commands.ReleaseInventory.class));
    }

    @Test
    void paymentFailureReleasesInventory() {
        saga.handle("m1", new Replies.InventoryReserved(order.getId()));
        saga.handle("m2", new Replies.PaymentFailed(order.getId(), "declined"));

        assertEquals(OrderStatus.CANCELLED, order.getStatus());
        verify(outbox).enqueue(eq(Topics.INVENTORY_COMMANDS), any(Commands.ReleaseInventory.class));
    }

    @Test
    void duplicateAndOutOfOrderRepliesAreIgnored() {
        when(idempotency.firstTime("dup")).thenReturn(false);
        saga.handle("dup", new Replies.InventoryReserved(order.getId()));
        assertEquals(OrderStatus.CREATED, order.getStatus());

        // payment reply while still CREATED is out of order
        saga.handle("m1", new Replies.PaymentCompleted(order.getId(), "pay-1"));
        assertEquals(OrderStatus.CREATED, order.getStatus());
        verify(outbox, never()).enqueue(eq(Topics.SHIPPING_COMMANDS), any());
    }
}
