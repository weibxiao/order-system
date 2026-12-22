package com.example.ordering.shipping;

import com.example.ordering.common.inbox.IdempotencyService;
import com.example.ordering.common.messaging.Commands.CreateShipment;
import com.example.ordering.common.messaging.Message;
import com.example.ordering.common.messaging.Replies.ShipmentCreated;
import com.example.ordering.common.messaging.Replies.ShipmentFailed;
import com.example.ordering.common.messaging.Topics;
import com.example.ordering.common.outbox.OutboxService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ShippingService {

    private static final Logger log = LoggerFactory.getLogger(ShippingService.class);

    private final ShipmentRepository shipments;
    private final CarrierClient carrier;
    private final OutboxService outbox;
    private final IdempotencyService idempotency;

    public ShippingService(ShipmentRepository shipments, CarrierClient carrier,
                           OutboxService outbox, IdempotencyService idempotency) {
        this.shipments = shipments;
        this.carrier = carrier;
        this.outbox = outbox;
        this.idempotency = idempotency;
    }

    @Transactional
    public void handle(String messageId, Message message) {
        if (!idempotency.firstTime(messageId)) {
            log.info("Duplicate message {} ignored", messageId);
            return;
        }
        if (!(message instanceof CreateShipment cmd)) {
            throw new IllegalArgumentException("Unsupported message " + message.getClass().getSimpleName());
        }
        if (shipments.existsById(cmd.orderId())) {
            log.info("Shipment for order {} already handled", cmd.orderId());
            return;
        }
        var result = carrier.book(cmd.orderId(), cmd.address());
        if (result.booked()) {
            shipments.save(new Shipment(cmd.orderId(), cmd.address(), Shipment.Status.CREATED, result.trackingNumber(), null));
            outbox.enqueue(Topics.SAGA_REPLIES, new ShipmentCreated(cmd.orderId(), result.trackingNumber()));
        } else {
            shipments.save(new Shipment(cmd.orderId(), cmd.address(), Shipment.Status.FAILED, null, result.reason()));
            outbox.enqueue(Topics.SAGA_REPLIES, new ShipmentFailed(cmd.orderId(), result.reason()));
        }
    }
}
