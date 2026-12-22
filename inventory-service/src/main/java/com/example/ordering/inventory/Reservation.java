package com.example.ordering.inventory;

import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.Table;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Stock held for an order; the primary key is the order id, which makes reserve/release naturally idempotent. */
@Entity
@Table(name = "reservation")
public class Reservation {

    public enum Status { RESERVED, RELEASED }

    @Id
    @Column(name = "order_id")
    private UUID orderId;
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Status status;
    @ElementCollection(fetch = FetchType.EAGER)
    @CollectionTable(name = "reservation_line", joinColumns = @JoinColumn(name = "reservation_id"))
    private List<ReservedLine> lines = new ArrayList<>();

    protected Reservation() {}

    public Reservation(UUID orderId, Map<String, Integer> quantities) {
        this.orderId = orderId;
        this.status = Status.RESERVED;
        quantities.forEach((sku, qty) -> lines.add(new ReservedLine(sku, qty)));
    }

    public void release() { this.status = Status.RELEASED; }
    public UUID getOrderId() { return orderId; }
    public Status getStatus() { return status; }
    public List<ReservedLine> getLines() { return lines; }
}
