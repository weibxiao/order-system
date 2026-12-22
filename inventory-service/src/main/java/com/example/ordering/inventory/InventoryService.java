package com.example.ordering.inventory;

import com.example.ordering.common.inbox.IdempotencyService;
import com.example.ordering.common.messaging.Commands.ReleaseInventory;
import com.example.ordering.common.messaging.Commands.ReserveInventory;
import com.example.ordering.common.messaging.Message;
import com.example.ordering.common.messaging.Replies.InventoryRejected;
import com.example.ordering.common.messaging.Replies.InventoryReserved;
import com.example.ordering.common.messaging.Topics;
import com.example.ordering.common.outbox.OutboxService;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final StockItemRepository stock;
    private final ReservationRepository reservations;
    private final OutboxService outbox;
    private final IdempotencyService idempotency;

    public InventoryService(StockItemRepository stock, ReservationRepository reservations,
                            OutboxService outbox, IdempotencyService idempotency) {
        this.stock = stock;
        this.reservations = reservations;
        this.outbox = outbox;
        this.idempotency = idempotency;
    }

    /** One transaction: dedupe check + stock change + reply in the outbox. Any exception rolls all of it back. */
    @Transactional
    public void handle(String messageId, Message message) {
        if (!idempotency.firstTime(messageId)) {
            log.info("Duplicate message {} ignored", messageId);
            return;
        }
        switch (message) {
            case ReserveInventory cmd -> reserve(cmd);
            case ReleaseInventory cmd -> release(cmd);
            default -> throw new IllegalArgumentException("Unsupported message " + message.getClass().getSimpleName());
        }
    }

    private void reserve(ReserveInventory cmd) {
        if (reservations.existsById(cmd.orderId())) {
            log.info("Reservation for order {} already exists", cmd.orderId());
            return;
        }
        Map<String, Integer> required = cmd.lines().stream().collect(Collectors.groupingBy(
                l -> l.sku(), TreeMap::new, Collectors.summingInt(l -> l.quantity())));
        Map<String, StockItem> locked = stock.lockBySkus(required.keySet()).stream()
                .collect(Collectors.toMap(StockItem::getSku, Function.identity()));

        for (var entry : required.entrySet()) {
            StockItem item = locked.get(entry.getKey());
            if (item == null || item.getAvailable() < entry.getValue()) {
                log.info("Order {} rejected: insufficient stock for {}", cmd.orderId(), entry.getKey());
                outbox.enqueue(Topics.SAGA_REPLIES,
                        new InventoryRejected(cmd.orderId(), "insufficient stock for " + entry.getKey()));
                return;
            }
        }
        required.forEach((sku, qty) -> locked.get(sku).remove(qty));
        reservations.save(new Reservation(cmd.orderId(), required));
        outbox.enqueue(Topics.SAGA_REPLIES, new InventoryReserved(cmd.orderId()));
        log.info("Reserved stock for order {}", cmd.orderId());
    }

    /** Compensation. Releasing something that was never reserved (or was already released) is a no-op. */
    private void release(ReleaseInventory cmd) {
        reservations.findById(cmd.orderId())
                .filter(r -> r.getStatus() == Reservation.Status.RESERVED)
                .ifPresentOrElse(r -> {
                    Map<String, Integer> qty = r.getLines().stream()
                            .collect(Collectors.toMap(ReservedLine::sku, ReservedLine::quantity));
                    stock.lockBySkus(qty.keySet()).forEach(item -> item.add(qty.get(item.getSku())));
                    r.release();
                    log.info("Released stock for order {}", cmd.orderId());
                }, () -> log.info("Nothing to release for order {}", cmd.orderId()));
    }
}
