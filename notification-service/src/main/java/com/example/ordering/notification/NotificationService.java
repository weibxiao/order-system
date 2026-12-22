package com.example.ordering.notification;

import com.example.ordering.common.inbox.IdempotencyService;
import com.example.ordering.common.messaging.Commands.SendNotification;
import com.example.ordering.common.messaging.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Delivery is at-least-once: the inbox prevents re-sending on redelivery of an already committed message, but a crash
 * between "email sent" and "transaction committed" can still produce one duplicate email.
 */
@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final EmailDispatcher dispatcher;
    private final NotificationLogRepository logs;
    private final IdempotencyService idempotency;

    public NotificationService(EmailDispatcher dispatcher, NotificationLogRepository logs, IdempotencyService idempotency) {
        this.dispatcher = dispatcher;
        this.logs = logs;
        this.idempotency = idempotency;
    }

    @Transactional
    public void handle(String messageId, Message message) {
        if (!idempotency.firstTime(messageId)) {
            log.info("Duplicate message {} ignored", messageId);
            return;
        }
        if (!(message instanceof SendNotification cmd)) {
            throw new IllegalArgumentException("Unsupported message " + message.getClass().getSimpleName());
        }
        dispatcher.send(cmd.to(), cmd.subject(), cmd.body());
        logs.save(new NotificationLog(cmd.orderId(), cmd.to(), cmd.subject()));
    }
}
