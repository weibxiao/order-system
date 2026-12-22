package com.example.ordering.order.domain;

import java.math.BigDecimal;

import jakarta.persistence.AttributeOverride;
import jakarta.persistence.AttributeOverrides;
import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

@Embeddable
@AttributeOverrides({
    @AttributeOverride(name = "sku", column = @Column(name = "sku")),
    @AttributeOverride(name = "quantity", column = @Column(name = "available")),
    @AttributeOverride(name = "unitPrice", column = @Column(name = "unit_price"))
})
public record LineItem(String sku, int quantity, BigDecimal unitPrice) {
}
