package com.example.ordering.order.domain;

import com.example.ordering.common.messaging.Commands;
import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Entity
@Table(name = "customer_order")
public class Order {

    @Id
    private UUID id;
    @Column(name = "customer_id", nullable = false)
    private String customerId;
    @Column(name = "customer_email", nullable = false)
    private String customerEmail;
    @Column(name = "shipping_address", nullable = false)
    private String shippingAddress;
    @Column(name = "total_amount", nullable = false, precision = 19, scale = 2)
    private BigDecimal totalAmount;
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;
    @Column(name = "failure_reason", length = 500)
    private String failureReason;
    @Column(name = "tracking_number")
    private String trackingNumber;
    @Version
    private Long version;
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "order_line", joinColumns = @JoinColumn(name = "order_id"))
    private List<LineItem> lines = new ArrayList<>();

    protected Order() {}

    public Order(String customerId, String customerEmail, String shippingAddress, List<LineItem> lines) {
        this.id = UUID.randomUUID();
        this.customerId = customerId;
        this.customerEmail = customerEmail;
        this.shippingAddress = shippingAddress;
        this.lines = new ArrayList<>(lines);
        this.totalAmount = lines.stream()
                .map(l -> l.unitPrice().multiply(BigDecimal.valueOf(l.quantity())))
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        this.status = OrderStatus.CREATED;
        this.createdAt = Instant.now();
        this.updatedAt = this.createdAt;
        this.version = null;
    }

    public void moveTo(OrderStatus next) {
        this.status = next;
        this.updatedAt = Instant.now();
    }

    public void cancel(String reason) {
        this.failureReason = reason;
        moveTo(OrderStatus.CANCELLED);
    }

    public void complete(String trackingNumber) {
        this.trackingNumber = trackingNumber;
        moveTo(OrderStatus.COMPLETED);
    }

    public List<Commands.OrderLine> toCommandLines() {
        return lines.stream().map(l -> new Commands.OrderLine(l.sku(), l.quantity(), l.unitPrice())).toList();
    }

    public UUID getId() { return id; }
    public String getCustomerId() { return customerId; }
    public String getCustomerEmail() { return customerEmail; }
    public String getShippingAddress() { return shippingAddress; }
    public BigDecimal getTotalAmount() { return totalAmount; }
    public OrderStatus getStatus() { return status; }
    public String getFailureReason() { return failureReason; }
    public String getTrackingNumber() { return trackingNumber; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public List<LineItem> getLines() { return lines; }
}
