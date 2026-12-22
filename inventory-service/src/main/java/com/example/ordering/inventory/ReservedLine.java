package com.example.ordering.inventory;

import jakarta.persistence.Embeddable;

@Embeddable
public record ReservedLine(String sku, int quantity) {
}
