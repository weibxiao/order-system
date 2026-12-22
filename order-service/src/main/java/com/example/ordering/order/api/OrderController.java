package com.example.ordering.order.api;

import com.example.ordering.order.domain.LineItem;
import com.example.ordering.order.domain.Order;
import com.example.ordering.order.domain.OrderStatus;
import com.example.ordering.order.saga.OrderService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import java.math.BigDecimal;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    public record ItemRequest(@NotBlank String sku, @Min(1) int quantity, @NotNull @DecimalMin("0.01") BigDecimal unitPrice) {}

    public record CreateOrderRequest(@NotBlank String customerId,
                                     @NotBlank @Email String customerEmail,
                                     @NotBlank String shippingAddress,
                                     @NotEmpty List<@Valid ItemRequest> items) {}

    public record OrderResponse(UUID id, OrderStatus status, BigDecimal totalAmount, String failureReason,
                                String trackingNumber, Instant createdAt, Instant updatedAt) {
        static OrderResponse from(Order o) {
            return new OrderResponse(o.getId(), o.getStatus(), o.getTotalAmount(), o.getFailureReason(),
                    o.getTrackingNumber(), o.getCreatedAt(), o.getUpdatedAt());
        }
    }

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    /** 202: the order is accepted and the saga runs asynchronously; poll GET for the outcome. */
    @PostMapping
    public ResponseEntity<OrderResponse> create(@Valid @RequestBody CreateOrderRequest request) {
        List<LineItem> lines = request.items().stream()
                .map(i -> new LineItem(i.sku(), i.quantity(), i.unitPrice())).toList();
        Order order = orderService.createOrder(request.customerId(), request.customerEmail(), request.shippingAddress(), lines);
        return ResponseEntity.accepted().location(URI.create("/api/orders/" + order.getId())).body(OrderResponse.from(order));
    }

    @GetMapping("/{id}")
    public OrderResponse get(@PathVariable UUID id) {
        return orderService.find(id).map(OrderResponse::from)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found"));
    }
}
