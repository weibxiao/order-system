package com.example.ordering.order.saga;

import com.example.ordering.common.messaging.Commands;
import com.example.ordering.common.messaging.Topics;
import com.example.ordering.common.outbox.OutboxService;
import com.example.ordering.order.domain.LineItem;
import com.example.ordering.order.domain.Order;
import com.example.ordering.order.domain.OrderRepository;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Starts the saga: persists the order and, in the same transaction, queues the first command. */
@Service
public class OrderService {

    private final OrderRepository orders;
    private final OutboxService outbox;

    public OrderService(OrderRepository orders, OutboxService outbox) {
        this.orders = orders;
        this.outbox = outbox;
    }

    @Transactional
    public Order createOrder(String customerId, String email, String address, List<LineItem> lines) {
        Order order = orders.save(new Order(customerId, email, address, lines));
        outbox.enqueue(Topics.INVENTORY_COMMANDS, new Commands.ReserveInventory(order.getId(), order.toCommandLines()));
        outbox.enqueue(Topics.NOTIFICATION_COMMANDS, new Commands.SendNotification(order.getId(), email,
                "Order " + order.getId() + " received", "We received your order and are processing it."));
        return order;
    }
    
    @Transactional
    public Order createOrder(Order order) {
        order = orders.save(order);
        outbox.enqueue(Topics.INVENTORY_COMMANDS, new Commands.ReserveInventory(order.getId(), order.toCommandLines()));
        outbox.enqueue(Topics.NOTIFICATION_COMMANDS, new Commands.SendNotification(order.getId(), order.getCustomerEmail(),
                "Order " + order.getId() + " received", "We received your order and are processing it."));
        return order;
    }

    @Transactional(readOnly = true)
    public Optional<Order> find(UUID id) {
        return orders.findById(id);
    }
}
