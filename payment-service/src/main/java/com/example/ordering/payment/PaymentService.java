package com.example.ordering.payment;

import com.example.ordering.common.inbox.IdempotencyService;
import com.example.ordering.common.messaging.Commands.ProcessPayment;
import com.example.ordering.common.messaging.Commands.RefundPayment;
import com.example.ordering.common.messaging.Message;
import com.example.ordering.common.messaging.Replies.PaymentCompleted;
import com.example.ordering.common.messaging.Replies.PaymentFailed;
import com.example.ordering.common.messaging.Topics;
import com.example.ordering.common.outbox.OutboxService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository payments;
    private final PaymentGateway gateway;
    private final OutboxService outbox;
    private final IdempotencyService idempotency;

    public PaymentService(PaymentRepository payments, PaymentGateway gateway,
                          OutboxService outbox, IdempotencyService idempotency) {
        this.payments = payments;
        this.gateway = gateway;
        this.outbox = outbox;
        this.idempotency = idempotency;
    }

    @Transactional
    public void handle(String messageId, Message message) {
        if (!idempotency.firstTime(messageId)) {
            log.info("Duplicate message {} ignored", messageId);
            return;
        }
        switch (message) {
            case ProcessPayment cmd -> charge(cmd);
            case RefundPayment cmd -> refund(cmd);
            default -> throw new IllegalArgumentException("Unsupported message " + message.getClass().getSimpleName());
        }
    }

    private void charge(ProcessPayment cmd) {
        if (payments.existsById(cmd.orderId())) {
            log.info("Payment for order {} already handled", cmd.orderId());
            return;
        }
        // Technical failures are already absorbed by retry/circuit breaker and surface as an unsuccessful result.
        var result = gateway.charge(cmd.orderId(), cmd.amount());
        if (result.approved()) {
            payments.save(new Payment(cmd.orderId(), cmd.amount(), Payment.Status.COMPLETED, result.reference(), null));
            outbox.enqueue(Topics.SAGA_REPLIES, new PaymentCompleted(cmd.orderId(), result.reference()));
        } else {
            payments.save(new Payment(cmd.orderId(), cmd.amount(), Payment.Status.FAILED, null, result.reason()));
            outbox.enqueue(Topics.SAGA_REPLIES, new PaymentFailed(cmd.orderId(), result.reason()));
        }
    }

    /** Compensation: only a COMPLETED payment is refunded; anything else is a no-op (idempotent). */
    private void refund(RefundPayment cmd) {
        payments.findById(cmd.orderId())
                .filter(p -> p.getStatus() == Payment.Status.COMPLETED)
                .ifPresent(p -> {
                    gateway.refund(cmd.orderId()); // throws if unavailable -> Kafka retry -> DLT
                    p.markRefunded();
                    log.info("Refunded order {}", cmd.orderId());
                });
    }
}
