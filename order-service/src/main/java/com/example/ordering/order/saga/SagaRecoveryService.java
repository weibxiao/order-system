package com.example.ordering.order.saga;

import com.example.ordering.common.messaging.Commands;
import com.example.ordering.common.messaging.Topics;
import com.example.ordering.common.outbox.OutboxService;
import com.example.ordering.order.domain.Order;
import com.example.ordering.order.domain.OrderRepository;
import com.example.ordering.order.domain.OrderStatus;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Times out sagas waiting on a participant and schedules safe, idempotent compensations. */
@Component
@ConditionalOnProperty(name = "saga.recovery.enabled", havingValue = "true", matchIfMissing = true)
public class SagaRecoveryService {

    private static final Logger log = LoggerFactory.getLogger(SagaRecoveryService.class);
    private static final List<OrderStatus> IN_PROGRESS = List.of(
            OrderStatus.CREATED, OrderStatus.INVENTORY_RESERVED, OrderStatus.PAID);

    private final OrderRepository orders;
    private final OutboxService outbox;
    private final Duration timeout;
    private final int batchSize;
    private final MeterRegistry meters;

    public SagaRecoveryService(OrderRepository orders, OutboxService outbox,
                               MeterRegistry meters,
                               @Value("${saga.recovery.timeout:PT10M}") Duration timeout,
                               @Value("${saga.recovery.batch-size:100}") int batchSize) {
        this.orders = orders;
        this.outbox = outbox;
        this.meters = meters;
        this.timeout = timeout;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${saga.recovery.poll-interval-ms:30000}")
    @Transactional
    public void recoverStaleOrders() {
        Instant cutoff = Instant.now().minus(timeout);
        List<Order> stale = orders.lockStaleOrders(IN_PROGRESS, cutoff, batchSize);
        for (Order order : stale) {
            OrderStatus waitingAt = order.getStatus();
            // The previous step may have succeeded even if its reply was lost. These compensations are
            // deliberately safe when the participant has no corresponding reservation/payment.
            if (waitingAt == OrderStatus.INVENTORY_RESERVED || waitingAt == OrderStatus.PAID) {
                outbox.enqueue(Topics.PAYMENT_COMMANDS, new Commands.RefundPayment(order.getId()));
            }
            outbox.enqueue(Topics.INVENTORY_COMMANDS, new Commands.ReleaseInventory(order.getId()));
            String reason = "Saga timed out waiting for " + waitingAt + " reply after " + timeout;
            order.cancel(reason);
            outbox.enqueue(Topics.NOTIFICATION_COMMANDS,
                    new Commands.SendNotification(order.getId(), order.getCustomerEmail(),
                            "Order " + order.getId() + " cancelled", "Sorry, your order was cancelled. " + reason));
            log.error("Saga timed out for order {} in state {}; compensations queued", order.getId(), waitingAt);
            meters.counter("saga.orders.timed.out", "waiting_at", waitingAt.name()).increment();
        }
    }
}
