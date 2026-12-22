package com.example.ordering.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.ordering.common.messaging.Commands;
import com.example.ordering.common.messaging.Topics;
import com.example.ordering.common.outbox.OutboxService;
import com.example.ordering.order.domain.LineItem;
import com.example.ordering.order.domain.Order;
import com.example.ordering.order.domain.OrderRepository;
import com.example.ordering.order.domain.OrderStatus;
import com.example.ordering.order.saga.SagaRecoveryService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class SagaRecoveryServiceTest {

    private final OrderRepository orders = mock(OrderRepository.class);
    private final OutboxService outbox = mock(OutboxService.class);

    @Test
    void stalePaidSagaIsCancelledAndRefundAndReleaseAreQueued() {
        Order order = new Order("c1", "c1@example.com", "1 Main St",
                List.of(new LineItem("SKU-1", 1, new BigDecimal("10.00"))));
        order.moveTo(OrderStatus.PAID);
        when(orders.lockStaleOrders(any(), any(Instant.class), eq(25))).thenReturn(List.of(order));
        SagaRecoveryService recovery = new SagaRecoveryService(orders, outbox, new SimpleMeterRegistry(),
                Duration.ofMinutes(10), 25);

        recovery.recoverStaleOrders();

        assertEquals(OrderStatus.CANCELLED, order.getStatus());
        verify(outbox).enqueue(eq(Topics.PAYMENT_COMMANDS), any(Commands.RefundPayment.class));
        verify(outbox).enqueue(eq(Topics.INVENTORY_COMMANDS), any(Commands.ReleaseInventory.class));
        verify(outbox).enqueue(eq(Topics.NOTIFICATION_COMMANDS), any(Commands.SendNotification.class));
    }

    @Test
    void staleCreatedSagaOnlyReleasesInventory() {
        Order order = new Order("c1", "c1@example.com", "1 Main St",
                List.of(new LineItem("SKU-1", 1, new BigDecimal("10.00"))));
        when(orders.lockStaleOrders(any(), any(Instant.class), eq(25))).thenReturn(List.of(order));
        SagaRecoveryService recovery = new SagaRecoveryService(orders, outbox, new SimpleMeterRegistry(),
                Duration.ofMinutes(10), 25);

        recovery.recoverStaleOrders();

        verify(outbox).enqueue(eq(Topics.INVENTORY_COMMANDS), any(Commands.ReleaseInventory.class));
        verify(outbox, org.mockito.Mockito.never())
                .enqueue(eq(Topics.PAYMENT_COMMANDS), any(Commands.RefundPayment.class));
    }
}
