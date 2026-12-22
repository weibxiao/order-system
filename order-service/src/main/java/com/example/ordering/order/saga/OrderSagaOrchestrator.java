package com.example.ordering.order.saga;

import com.example.ordering.common.inbox.IdempotencyService;
import com.example.ordering.common.messaging.Commands;
import com.example.ordering.common.messaging.Reply;
import com.example.ordering.common.messaging.Replies.InventoryRejected;
import com.example.ordering.common.messaging.Replies.InventoryReserved;
import com.example.ordering.common.messaging.Replies.PaymentCompleted;
import com.example.ordering.common.messaging.Replies.PaymentFailed;
import com.example.ordering.common.messaging.Replies.ShipmentCreated;
import com.example.ordering.common.messaging.Replies.ShipmentFailed;
import com.example.ordering.common.messaging.Topics;
import com.example.ordering.common.outbox.OutboxService;
import com.example.ordering.order.domain.Order;
import com.example.ordering.order.domain.OrderRepository;
import com.example.ordering.order.domain.OrderStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Orchestration-based saga:
 *
 *   ReserveInventory -> ProcessPayment -> CreateShipment -> COMPLETED
 *
 * Failure handling (compensating transactions, queued through the outbox in the same DB transaction as the state change):
 *   inventory rejected -> cancel
 *   payment failed     -> ReleaseInventory, cancel
 *   shipment failed    -> RefundPayment + ReleaseInventory, cancel
 *
 * Every reply is processed at most once (inbox) and only if the order is in the state that reply is valid for,
 * so duplicates and late/out-of-order replies are ignored.
 */
@Service
public class OrderSagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(OrderSagaOrchestrator.class);

    private final OrderRepository orders;
    private final OutboxService outbox;
    private final IdempotencyService idempotency;

    public OrderSagaOrchestrator(OrderRepository orders, OutboxService outbox, IdempotencyService idempotency) {
        this.orders = orders;
        this.outbox = outbox;
        this.idempotency = idempotency;
    }

    @Transactional
    public void handle(String messageId, Reply reply) {
        if (!idempotency.firstTime(messageId)) {
            log.info("Duplicate {} ({}) ignored", reply.getClass().getSimpleName(), messageId);
            return;
        }
        Order order = orders.findById(reply.orderId()).orElse(null);
        if (order == null) {
            log.warn("Reply {} for unknown order {}", reply.getClass().getSimpleName(), reply.orderId());
            return;
        }
        switch (reply) {
            case InventoryReserved r -> onInventoryReserved(order);
            case InventoryRejected r -> onInventoryRejected(order, r.reason());
            case PaymentCompleted r -> onPaymentCompleted(order);
            case PaymentFailed r -> onPaymentFailed(order, r.reason());
            case ShipmentCreated r -> onShipmentCreated(order, r.trackingNumber());
            case ShipmentFailed r -> onShipmentFailed(order, r.reason());
        }
    }

    private void onInventoryReserved(Order order) {
        if (!expect(order, OrderStatus.CREATED)) return;
        order.moveTo(OrderStatus.INVENTORY_RESERVED);
        outbox.enqueue(Topics.PAYMENT_COMMANDS,
                new Commands.ProcessPayment(order.getId(), order.getCustomerId(), order.getTotalAmount()));
    }

    private void onInventoryRejected(Order order, String reason) {
        if (!expect(order, OrderStatus.CREATED)) return;
        cancel(order, "Inventory unavailable: " + reason);
    }

    private void onPaymentCompleted(Order order) {
        if (!expect(order, OrderStatus.INVENTORY_RESERVED)) return;
        order.moveTo(OrderStatus.PAID);
        outbox.enqueue(Topics.SHIPPING_COMMANDS,
                new Commands.CreateShipment(order.getId(), order.getShippingAddress(), order.toCommandLines()));
    }

    private void onPaymentFailed(Order order, String reason) {
        if (!expect(order, OrderStatus.INVENTORY_RESERVED)) return;
        outbox.enqueue(Topics.INVENTORY_COMMANDS, new Commands.ReleaseInventory(order.getId()));
        cancel(order, "Payment failed: " + reason);
    }

    private void onShipmentCreated(Order order, String trackingNumber) {
        if (!expect(order, OrderStatus.PAID)) return;
        order.complete(trackingNumber);
        notifyCustomer(order, "Order " + order.getId() + " shipped",
                "Your order is on its way. Tracking number: " + trackingNumber);
    }

    private void onShipmentFailed(Order order, String reason) {
        if (!expect(order, OrderStatus.PAID)) return;
        outbox.enqueue(Topics.PAYMENT_COMMANDS, new Commands.RefundPayment(order.getId()));
        outbox.enqueue(Topics.INVENTORY_COMMANDS, new Commands.ReleaseInventory(order.getId()));
        cancel(order, "Shipping failed: " + reason);
    }

    private void cancel(Order order, String reason) {
        order.cancel(reason);
        notifyCustomer(order, "Order " + order.getId() + " cancelled", "Sorry, your order was cancelled. Reason: " + reason);
    }

    private void notifyCustomer(Order order, String subject, String body) {
        outbox.enqueue(Topics.NOTIFICATION_COMMANDS,
                new Commands.SendNotification(order.getId(), order.getCustomerEmail(), subject, body));
    }

    private boolean expect(Order order, OrderStatus expected) {
        if (order.getStatus() == expected) return true;
        log.warn("Order {} is {} but a reply valid for {} arrived; ignoring", order.getId(), order.getStatus(), expected);
        return false;
    }
}
